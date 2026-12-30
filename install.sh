#!/usr/bin/env bash
# Installs the kreplay agent skill, so that AI agents such as Claude Code know how to use kreplay.
#
# Usage:
#   ./install.sh                 install for the current user (~/.claude/skills/kreplay)
#   ./install.sh --project [DIR] install into a project (DIR/.claude/skills/kreplay, default: .)
#   ./install.sh --dest DIR      install into DIR/kreplay
#   ./install.sh --force         replace an existing directory that is not a kreplay skill
#
# Run it again after updating kreplay to update the skill. It installs the skill only; build or
# install the kreplay command itself as the README describes.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source_dir="$script_dir/skill/kreplay"
skills_dir="${CLAUDE_CONFIG_DIR:-$HOME/.claude}/skills"
force=false

usage() {
  sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dest)
      [[ $# -ge 2 ]] || { echo "error: --dest needs a directory" >&2; exit 2; }
      skills_dir="$2"
      shift 2
      ;;
    --project)
      if [[ $# -ge 2 && "$2" != --* ]]; then
        skills_dir="$2/.claude/skills"
        shift 2
      else
        skills_dir="$PWD/.claude/skills"
        shift
      fi
      ;;
    --force)
      force=true
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ ! -f "$source_dir/SKILL.md" ]]; then
  echo "error: $source_dir/SKILL.md not found; run this script from the kreplay repository" >&2
  exit 1
fi

target="$skills_dir/kreplay"
if [[ -e "$target" && "$force" != true ]]; then
  if ! grep -q '^name: kreplay$' "$target/SKILL.md" 2>/dev/null; then
    echo "error: $target exists and is not a kreplay skill; use --force to replace it" >&2
    exit 1
  fi
fi

mkdir -p "$skills_dir"
staging="$(mktemp -d "$skills_dir/.kreplay-install.XXXXXX")"
trap 'rm -rf "$staging"' EXIT
cp -R "$source_dir/." "$staging/"
rm -rf "$target"
mv "$staging" "$target"
trap - EXIT

echo "Installed the kreplay skill in $target"
if ! command -v kreplay >/dev/null 2>&1; then
  if [[ -x "$script_dir/bin/kreplay" ]]; then
    echo "Note: add $script_dir/bin to your PATH so agents can run kreplay."
  else
    echo "Note: the kreplay command is not on your PATH yet. Build it with ./gradlew installDist" \
    "and add build/install/kreplay/bin to PATH, or install a release (see README.md)."
  fi
fi
