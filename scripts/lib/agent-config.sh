# shellcheck shell=bash
# The agent's eyes (MCP servers), judgment (Confluent Agent Skills) and limits (which tools run
# without asking, which are denied) for the demo folder. Source after common.sh.
#   prepare_agent_tooling      deploy.sh: fills the caches (mcp-confluent, skills, Python wheels)
#   write_agent_config <dir>   reset.sh: writes the project-scoped config into the demo folder
# Claude Code is the primary agent; IBM Bob is supported side by side (its own files under .bob/).

AGENT_CONFIG_DIR="${ROOT}/platform/agent"
CMF_MCP_URL="${CMF_URL}/mcp/v1alpha1"   # 127.0.0.1:9876: the local URL Confluent's managed MCP policy accepts

# Read-only tools: they run without asking. Everything else that writes asks the presenter.
CONFLUENT_READ_TOOLS="list-topics consume-messages get-partition-offsets list-consumer-groups
  describe-consumer-group get-consumer-group-lag get-topic-config list-schemas
  search-product-docs get-product-doc-page explain-disabled-tools list-configured-connections
  config-help describe-configured-connection"
CMF_READ_TOOLS="get_cmfoverview list_flinkenvironments get_flinkenvironment list_flinkcomputepools
  get_flinkcomputepool list_kafkacatalogs list_flinkstatements get_flinkstatement
  get_flinkstatementresults list_flinkstatementexceptions list_flinkapplications get_flinkapplication"
# Claude Code never lets the agent run these (CMF's write tools are all-or-nothing). A statement it
# created itself it can still delete, after a prompt.
CMF_DENIED_TOOLS="delete_flinkenvironment delete_flinkcomputepool delete_flinkapplication
  delete_flinksecret delete_flinksavepoint delete_flinkdetachedsavepoint bulk_delete_flinksavepoints"

# words_to_json <prefix> "<words>": ["<prefix>word", ...]
words_to_json() { tr -s '[:space:]' '\n' <<<"$2" | jq -R --arg p "$1" 'select(length > 0) | $p + .' | jq -s .; }

# mcp-confluent, the same command for both agents and for the checks. It runs on the default node,
# which must be Node 22: its native Kafka module has no build for newer releases.
MCP_CONFLUENT_CMD=(npx -y @confluentinc/mcp-confluent)

# mcp_confluent_tools <block-list file>: the tools the server exposes with the demo credentials.
mcp_confluent_tools() {
  local conf rc=0; conf="$(mktemp)"
  render_secrets "${AGENT_CONFIG_DIR}/mcp-confluent.yaml.tmpl" > "$conf"
  # Without colours: the tool names must match as words.
  "${MCP_CONFLUENT_CMD[@]}" --config "$conf" --block-tools-file "$1" --list-tools 2>/dev/null | sed $'s/\x1b\\[[0-9;]*m//g' || rc=$?
  rm -f "$conf"
  return "$rc"
}

prepare_agent_tooling() {
  info "mcp-confluent (npx cache)"
  if ! mcp_confluent_tools "${AGENT_CONFIG_DIR}/blocked-tools.txt" >/dev/null; then
    # An npx cache entry installed under a newer Node keeps a broken native module: drop that entry
    # (it is only a cache) and install it again.
    local pkg
    for pkg in "${HOME}"/.npm/_npx/*/package.json; do
      if jq -e '.dependencies | has("@confluentinc/mcp-confluent")' "$pkg" >/dev/null 2>&1; then rm -rf "$(dirname "$pkg")"; fi
    done
    mcp_confluent_tools "${AGENT_CONFIG_DIR}/blocked-tools.txt" >/dev/null || die "mcp-confluent does not start: check that npm can reach its registry (npm view @confluentinc/mcp-confluent version)"
  fi

  info "Confluent Agent Skills at ${AGENT_SKILLS_COMMIT:0:7}"
  mkdir -p "$CACHE_DIR"
  [[ -d "${SKILLS_CACHE}/.git" ]] || git clone -q https://github.com/confluentinc/agent-skills "$SKILLS_CACHE"
  if ! git -C "$SKILLS_CACHE" cat-file -e "${AGENT_SKILLS_COMMIT}^{commit}" 2>/dev/null; then
    git -C "$SKILLS_CACHE" fetch -q origin
  fi
  git -C "$SKILLS_CACHE" -c advice.detachedHead=false checkout -q "$AGENT_SKILLS_COMMIT"

  info "Python wheels for the demo folder's .venv (${PYTHON_PACKAGES})"
  local pkgs tmp; read -r -a pkgs <<< "$PYTHON_PACKAGES"
  tmp="$(mktemp -d)"
  python3 -m venv "${tmp}/venv"
  # Public PyPI, ignoring any pip.conf: a corporate index needs a login that expires.
  PIP_CONFIG_FILE=/dev/null "${tmp}/venv/bin/pip" download -q --disable-pip-version-check -d "$WHEELS_CACHE" "${pkgs[@]}"
  rm -rf "$tmp"
}

# Writes the agent configuration into the demo folder $1 (absolute path). The folder is new: reset.sh
# has just created it from the seed.
write_agent_config() {
  local ws="$1" blocked
  blocked="$(cat "${AGENT_CONFIG_DIR}/blocked-tools.txt")"
  [[ -d "${SKILLS_CACHE}/skills" ]] || die "Skills cache missing: run ./deploy.sh"

  # Claude Code. Confluent's managed policy (allowManagedMcpServersOnly) accepts only the exact
  # command `npx -y @confluentinc/mcp-confluent --config config.yaml`: so no -p node@22 (Node 22 must
  # be the default node), no --block-tools-file (permissions.deny does that job) and ./config.yaml.
  (umask 077; render_secrets "${AGENT_CONFIG_DIR}/mcp-confluent.yaml.tmpl" > "${ws}/config.yaml")
  jq -n --arg url "$CMF_MCP_URL" '{mcpServers: {
      confluent: {type: "stdio", command: "npx", args: ["-y", "@confluentinc/mcp-confluent", "--config", "config.yaml"]},
      cmf: {type: "http", url: $url}}}' > "${ws}/.mcp.json"
  mkdir -p "${ws}/.claude/skills"
  # allow: read-only MCP tools and read-only kubectl. deny: the blocked mcp-confluent tools, the
  # destructive CMF tools, docker, kubectl delete, and reading the presenter's side (this repository,
  # and the secrets). A Bash `cat` is not covered by Read(): nothing
  # in the folder points the agent there. Sonnet at medium effort keeps it fast on stage; the
  # Confluent skills plugin is switched off for the folder (it carries its own copy of the skills).
  jq -n --arg ws "$ws" --arg repo "$ROOT" --arg secrets "$SECRETS_DIR" --arg lang "$DEMO_LANG" \
        --argjson c "$(words_to_json mcp__confluent__ "$CONFLUENT_READ_TOOLS")" \
        --argjson cmf "$(words_to_json mcp__cmf__ "$CMF_READ_TOOLS")" \
        --argjson blocked "$(words_to_json mcp__confluent__ "$blocked")" \
        --argjson cmfdeny "$(words_to_json mcp__cmf__ "$CMF_DENIED_TOOLS")" '
    {permissions: {
       allow: ($c + $cmf + ["Bash(kubectl get:*)", "Bash(kubectl describe:*)", "Bash(kubectl logs:*)", "Bash(kubectl top:*)",
                            "Bash(kubectl * get *)", "Bash(kubectl * describe *)", "Bash(kubectl * logs *)", "Bash(kubectl * top *)"]),
       deny: ($blocked + $cmfdeny
              + ["Bash(docker:*)", "Bash(docker *)", "Bash(kubectl delete:*)", "Bash(kubectl * delete *)"]
              + ([$repo, $secrets] | map("Read(/" + . + "/**)")))},
     enabledMcpjsonServers: ["confluent", "cmf"],
     enabledPlugins: {"streaming-skills-plugin@confluent-agent-skills": false},
     model: "sonnet", effortLevel: "medium",
     env: {KUBECONFIG: ($ws + "/.kube/config")}}
    + (if $lang == "es" then {language: "spanish"} else {} end)' > "${ws}/.claude/settings.json"
  # Claude Code honours the approval of project MCP servers only from settings.local.json (what its
  # own approval dialog writes); in settings.json both servers would sit at "Pending approval".
  echo '{"enabledMcpjsonServers": ["confluent", "cmf"]}' | jq . > "${ws}/.claude/settings.local.json"
  cp -R "${SKILLS_CACHE}/skills/." "${ws}/.claude/skills/"

  # IBM Bob (secondary): both servers in .bob/mcp.json with read-only tools in alwaysAllow (effective
  # only with "Use MCP servers" on under Auto-approve), the block list enforced by mcp-confluent itself.
  mkdir -p "${ws}/.bob/skills"
  (umask 077; render_secrets "${AGENT_CONFIG_DIR}/mcp-confluent.yaml.tmpl" > "${ws}/.bob/mcp-confluent.yaml")
  cp "${AGENT_CONFIG_DIR}/blocked-tools.txt" "${ws}/.bob/blocked-tools.txt"
  jq -n --arg ws "$ws" --arg url "$CMF_MCP_URL" \
        --argjson args "$(printf '%s\n' "${MCP_CONFLUENT_CMD[@]:1}" --config "${ws}/.bob/mcp-confluent.yaml" --block-tools-file "${ws}/.bob/blocked-tools.txt" | jq -R . | jq -s .)" \
        --argjson c "$(words_to_json '' "$CONFLUENT_READ_TOOLS")" --argjson cmf "$(words_to_json '' "$CMF_READ_TOOLS")" \
    '{mcpServers: {
       confluent: {command: "npx", args: $args, cwd: $ws, alwaysAllow: $c},
       cmf: {type: "streamable-http", url: $url, alwaysAllow: $cmf}}}' > "${ws}/.bob/mcp.json"
  cp -R "${SKILLS_CACHE}/skills/." "${ws}/.bob/skills/"
}
