#!/bin/bash
set -e -o pipefail
# Publish the manual of the package to its GitHub pages. The gate (`make docs`) builds the manual into
# `docs/v<version>`, which git ignores, so no commit of the package carries it. The pages are the branch `gh-pages` of
# the remote `origin`, which GitHub serves from its root. The branch holds the manual of each version in its own
# directory (e.g. `v0.2.0`), and an `index.html` which lists them, so a version's address is the same as when the
# manuals were committed into `docs`. This replaces the manual's directory in the branch, and pushes the branch as a
# single commit, so the repository holds one copy of each version and no history of them.
#
# Run it after pushing the commit the manual was built from: it refuses a tree with changes, or a commit other than its
# upstream's. The first run in a repository whose commit still has manuals in `docs` copies them into the branch. Set
# `PUBLISH_DOCS_DRY_RUN=1` to make the commit and list its versions without pushing it.

fail() {
    echo "publish_docs.sh: $*" >&2
    exit 1
}

VERSION=$(sed -n 's/^version = "\(.*\)"$/\1/p' Project.toml)
if [ -z "$VERSION" ]; then
    fail "no version in Project.toml"
fi
VERSION_NAME="v$VERSION"
MANUAL="docs/$VERSION_NAME"
if [ ! -f "$MANUAL/index.html" ]; then
    fail "no manual (run make docs): $MANUAL/index.html"
fi

if [ -n "$(git status --porcelain)" ]; then
    fail "the tree has changes; commit and push them first"
fi
# The pruning forgets a branch `gh-pages` deleted from the remote.
git fetch --quiet --prune origin
UPSTREAM=$(git rev-parse --verify --quiet '@{upstream}') || fail "the branch has no upstream"
if [ "$(git rev-parse HEAD)" != "$UPSTREAM" ]; then
    fail "the commit is not its upstream's; push it first"
fi

TEMPORARY=$(mktemp -d)
trap 'rm -rf "$TEMPORARY"' EXIT
SITE="$TEMPORARY/site"
mkdir "$SITE"

# The branch as it is now, or, at the first run, the manuals of the commit.
OLD_PAGES=$(git rev-parse --verify --quiet refs/remotes/origin/gh-pages || true)
if [ -n "$OLD_PAGES" ]; then
    git archive "$OLD_PAGES" | tar -x -C "$SITE"
else
    mapfile -t OLD_MANUALS < <(git ls-tree -d --name-only HEAD docs/ | grep '^docs/v[0-9]' || true)
    for OLD_MANUAL in "${OLD_MANUALS[@]}"; do
        git archive HEAD "$OLD_MANUAL" | tar -x -C "$TEMPORARY"
        mv "$TEMPORARY/$OLD_MANUAL" "$SITE/"
    done
fi

rsync -a --delete "$MANUAL/" "$SITE/$VERSION_NAME/"

# Without it, GitHub runs Jekyll on the pages, which drops the files whose names start with `_`.
touch "$SITE/.nojekyll"

REPOSITORY=$(basename "$(git remote get-url origin)" .git)
{
    echo '<!DOCTYPE html>'
    echo '<html lang="en">'
    echo '<head>'
    echo '<meta charset="utf-8">'
    echo "<title>$REPOSITORY</title>"
    echo '</head>'
    echo '<body>'
    echo "<h1>$REPOSITORY</h1>"
    echo '<p>The manual of each version:</p>'
    echo '<ul>'
    while read -r SITE_VERSION; do
        if [ ! -f "$SITE/$SITE_VERSION/index.html" ]; then
            fail "no index.html in the pages of: $SITE_VERSION"
        fi
        echo "<li><a href=\"$SITE_VERSION/index.html\">$SITE_VERSION</a></li>"
    done < <(find "$SITE" -mindepth 1 -maxdepth 1 -type d -name 'v[0-9]*' -printf '%f\n' | sort -V -r)
    echo '</ul>'
    echo '</body>'
    echo '</html>'
} > "$SITE/index.html"

# The commit is made by a separate index of the pages, so it touches neither the tree nor the index of the package.
# It adds the ignored files too, since the package's ignore rules are not the pages'.
GIT_DIRECTORY=$(git rev-parse --absolute-git-dir)
export GIT_INDEX_FILE="$TEMPORARY/index"
(cd "$SITE" && git --git-dir="$GIT_DIRECTORY" --work-tree=. add --all --force .)
TREE=$(git write-tree)
unset GIT_INDEX_FILE
if [ -n "$OLD_PAGES" ] && [ "$(git rev-parse "$OLD_PAGES^{tree}")" = "$TREE" ]; then
    echo "The pages are unchanged."
    exit 0
fi
COMMIT=$(echo "The manuals, with $VERSION_NAME of $(git rev-parse --short HEAD)." | git commit-tree "$TREE")

echo "The versions: $(git ls-tree -d --name-only "$COMMIT" | grep '^v[0-9]' | sort -V | tr '\n' ' ')"
if [ -n "$PUBLISH_DOCS_DRY_RUN" ]; then
    echo "A dry run: did not push $COMMIT."
    exit 0
fi
# The lease refuses the push if another run pushed the branch since this one fetched it, which would lose its version.
git push --quiet --force-with-lease="refs/heads/gh-pages:$OLD_PAGES" origin "$COMMIT:refs/heads/gh-pages"
echo "Published $VERSION_NAME: $COMMIT."
