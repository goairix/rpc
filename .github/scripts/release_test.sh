#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RELEASE_SH="${SCRIPT_DIR}/release.sh"

TMP_ROOT="$(mktemp -d)"
trap 'rm -rf "$TMP_ROOT"' EXIT

pass() { echo "PASS: $1"; }
fail() { echo "FAIL: $1" >&2; exit 1; }

assert_eq() {
    local actual="$1" expected="$2" msg="$3"
    [[ "$actual" == "$expected" ]] && pass "$msg" || fail "$msg: got '$actual', want '$expected'"
}

assert_contains() {
    local haystack="$1" needle="$2" msg="$3"
    [[ "$haystack" == *"$needle"* ]] && pass "$msg" || fail "$msg: missing '$needle'"
}

assert_not_contains() {
    local haystack="$1" needle="$2" msg="$3"
    [[ "$haystack" != *"$needle"* ]] && pass "$msg" || fail "$msg: unexpected '$needle'"
}

get_kv() {
    printf '%s\n' "$1" | awk -F= -v k="$2" '$1 == k { sub(/^[^=]*=/, ""); print; exit }'
}

REPO="${TMP_ROOT}/repo"
mkdir -p "$REPO"
git -C "$REPO" init -q
git -C "$REPO" config user.email "test@example.com"
git -C "$REPO" config user.name "Test User"

cat > "${REPO}/go.mod" <<'EOF'
module github.com/goairix/rpc

go 1.24.0
EOF

git -C "$REPO" add .
git -C "$REPO" commit -q -m "feat: initial release"
git -C "$REPO" tag v0.3.4

cat > "${REPO}/go.mod" <<'EOF'
module github.com/goairix/rpc

go 1.25.0
EOF

echo "// feat" >> "${REPO}/pool.go"
git -C "$REPO" add go.mod pool.go
git -C "$REPO" commit -q -m "feat(discovery): add thread-safe ClientPool connection cache"

echo "// breaking" >> "${REPO}/pool.go"
git -C "$REPO" add pool.go
git -C "$REPO" commit -q -m "feat!(core): drop legacy v0 API"

echo "// fix" >> "${REPO}/pool.go"
git -C "$REPO" add pool.go
git -C "$REPO" commit -q -m "fix(discovery): synchronize concurrent Close"

echo "// docs" >> "${REPO}/README.md"
git -C "$REPO" add README.md
git -C "$REPO" commit -q -m "docs: document ClientPool usage"

git -C "$REPO" commit --allow-empty -q -m "chore(release): release v0.3.5-rc.1"
git -C "$REPO" tag v0.3.5-rc.1

git -C "$REPO" commit --allow-empty -q -m "chore(release): release v0.3.5"
git -C "$REPO" tag v0.3.5

# 1. Prerelease tag
out="$(cd "$REPO" && TAG=v0.3.5-rc.1 DRY_RUN=1 bash "$RELEASE_SH" resolve)"
assert_eq "$(get_kv "$out" title)" "goairix/rpc v0.3.5-rc.1" "prerelease title"
assert_eq "$(get_kv "$out" prerelease)" "true" "prerelease flag"
assert_eq "$(get_kv "$out" latest)" "false" "prerelease latest=false"
assert_eq "$(get_kv "$out" previous_tag)" "v0.3.4" "prerelease previous_tag"

# 2. Stable tag skips prerelease in previous_tag and excludes chore(release)
out="$(cd "$REPO" && TAG=v0.3.5 DRY_RUN=1 bash "$RELEASE_SH" resolve)"
assert_eq "$(get_kv "$out" title)" "goairix/rpc v0.3.5" "stable title"
assert_eq "$(get_kv "$out" go_version)" "1.25.0" "stable go_version"
assert_eq "$(get_kv "$out" prerelease)" "false" "stable prerelease=false"
assert_eq "$(get_kv "$out" latest)" "true" "stable latest=true"
assert_eq "$(get_kv "$out" previous_tag)" "v0.3.4" "stable previous_tag skips rc"

notes="$(cat "$(get_kv "$out" notes_file)")"
assert_contains "$notes" "### 新功能" "notes has feat group"
assert_contains "$notes" "feat(discovery): add thread-safe ClientPool connection cache" "notes has feat commit"
assert_contains "$notes" "feat!(core): drop legacy v0 API" "notes groups feat!(scope) under feat"
assert_contains "$notes" "### 问题修复" "notes has fix group"
assert_contains "$notes" "fix(discovery): synchronize concurrent Close" "notes has fix commit"
assert_contains "$notes" "### 文档" "notes has docs group"
assert_contains "$notes" '最低 Go 版本：`1.25.0`' "notes has go version"
assert_contains "$notes" "go get github.com/goairix/rpc@v0.3.5" "notes has go get cmd"
assert_contains "$notes" "/compare/v0.3.4...v0.3.5" "notes has compare link"
assert_not_contains "$notes" "chore(release):" "notes excludes release bump commit"

# 3. Dry-run publish (full & notes-only) & warm
pub="$(cd "$REPO" && TAG=v0.3.5 DRY_RUN=1 bash "$RELEASE_SH" publish)"
assert_contains "$pub" "--latest" "dry-run publish marks latest"
pub_notes="$(cd "$REPO" && TAG=v0.3.5 DRY_RUN=1 NOTES_ONLY=1 bash "$RELEASE_SH" publish)"
assert_contains "$pub_notes" "gh release edit v0.3.5" "dry-run notes-only edits release"
warm="$(cd "$REPO" && TAG=v0.3.5 DRY_RUN=1 bash "$RELEASE_SH" warm)"
assert_contains "$warm" "github.com/goairix/rpc@v0.3.5" "dry-run warm module"

# 4. Resolving an older tag reads go.mod from that tag, not HEAD
old_out="$(cd "$REPO" && TAG=v0.3.4 DRY_RUN=1 bash "$RELEASE_SH" resolve)"
assert_eq "$(get_kv "$old_out" latest)" "false" "older tag latest=false"
assert_eq "$(get_kv "$old_out" go_version)" "1.24.0" "older tag reads go.mod from tag"

# 5. Mock gh create & idempotent edit
MOCK_BIN="${TMP_ROOT}/bin"
MOCK_LOG="${TMP_ROOT}/gh.log"
MOCK_EXISTS="${TMP_ROOT}/exists"
mkdir -p "$MOCK_BIN"
cat > "${MOCK_BIN}/gh" <<EOF
#!/usr/bin/env bash
printf '%s\n' "\$*" >> "${MOCK_LOG}"
if [[ "\$1" == "release" && "\$2" == "view" ]]; then
    [[ -f "${MOCK_EXISTS}" ]] && exit 0 || exit 1
fi
if [[ "\$1" == "release" && "\$2" == "create" ]]; then
    touch "${MOCK_EXISTS}"
fi
exit 0
EOF
chmod +x "${MOCK_BIN}/gh"

(cd "$REPO" && PATH="${MOCK_BIN}:${PATH}" TAG=v0.3.5 bash "$RELEASE_SH" publish)
(cd "$REPO" && PATH="${MOCK_BIN}:${PATH}" TAG=v0.3.5 bash "$RELEASE_SH" publish)
gh_log="$(cat "$MOCK_LOG")"
assert_contains "$gh_log" "release create v0.3.5 --verify-tag --title goairix/rpc v0.3.5" "mock gh release create invoked"
assert_contains "$gh_log" "release edit v0.3.5 --title goairix/rpc v0.3.5" "mock gh release edit invoked on rerun"

# 6. Submodule tag resolution (naming/etcd/v1.0.0)
mkdir -p "${REPO}/naming/etcd"
cat > "${REPO}/naming/etcd/go.mod" <<'EOF'
module github.com/goairix/rpc/naming/etcd

go 1.25.0
EOF
echo "// etcd" > "${REPO}/naming/etcd/backend.go"
git -C "$REPO" add naming/etcd/
git -C "$REPO" commit -q -m "feat(naming/etcd): extract etcd submodule"
git -C "$REPO" tag naming/etcd/v1.0.0-rc.1

echo "// etcd fix" >> "${REPO}/naming/etcd/backend.go"
git -C "$REPO" add naming/etcd/backend.go
git -C "$REPO" commit -q -m "fix(naming/etcd): handle compaction"
git -C "$REPO" tag naming/etcd/v1.0.0

sub_out="$(cd "$REPO" && TAG=naming/etcd/v1.0.0 DRY_RUN=1 bash "$RELEASE_SH" resolve)"
assert_eq "$(get_kv "$sub_out" module_dir)" "naming/etcd" "submodule module_dir"
assert_eq "$(get_kv "$sub_out" module_path)" "github.com/goairix/rpc/naming/etcd" "submodule module_path"
assert_eq "$(get_kv "$sub_out" version)" "v1.0.0" "submodule version"
assert_eq "$(get_kv "$sub_out" title)" "goairix/rpc/naming/etcd v1.0.0" "submodule title"
assert_eq "$(get_kv "$sub_out" latest)" "false" "submodule never steals Latest badge"
sub_notes="$(cat "$(get_kv "$sub_out" notes_file)")"
assert_contains "$sub_notes" "go get github.com/goairix/rpc/naming/etcd@v1.0.0" "submodule go get cmd"
assert_contains "$sub_notes" "fix(naming/etcd): handle compaction" "submodule notes includes submodule commit"
assert_not_contains "$sub_notes" "feat(discovery):" "submodule notes filters out root commits"

# 7. Invalid tag rejected
if (cd "$REPO" && TAG=invalid DRY_RUN=1 bash "$RELEASE_SH" resolve >/dev/null 2>&1); then
    fail "invalid tag should fail"
else
    pass "invalid tag rejected"
fi

echo "ALL RPC RELEASE SCRIPT TESTS PASSED"
