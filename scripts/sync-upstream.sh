#!/bin/sh
# Termux não tem /usr/bin/env; reexecuta em bash quando necessário.
[ -n "$BASH_VERSION" ] || exec bash "$0" "$@"
# Sincroniza este repositório com o repo base (upstream), publicando no origin.
#
#   ./scripts/sync-upstream.sh            # faz merge do que veio do base e envia
#   ./scripts/sync-upstream.sh --rebase   # reaplica nossos commits em cima do base
#   ./scripts/sync-upstream.sh --dry-run  # só mostra o que mudaria, não altera nada
#
# Regras:
#  - nunca sobrescreve o que existe no base;
#  - em conflito, para e mostra o estado, sem deixar o repositório no meio de um merge;
#  - falha cedo se os remotes não existirem.
set -euo pipefail

UPSTREAM_URL="https://github.com/darkk2493/MeuStreamMux-Android.git"
ORIGIN_URL="https://github.com/wendziin/StreamMuxdroid.git"
BRANCH="${SYNC_BRANCH:-main}"

MODE="merge"
DRY_RUN=0
for arg in "$@"; do
  case "$arg" in
    --rebase) MODE="rebase" ;;
    --dry-run) DRY_RUN=1 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "argumento desconhecido: $arg" >&2; exit 2 ;;
  esac
done

say() { printf '%s\n' "$*"; }
die() { printf 'erro: %s\n' "$*" >&2; exit 1; }

cd "$(git rev-parse --show-toplevel 2>/dev/null || true)" 2>/dev/null || die "rode dentro do repositório git"

# --- remotes -------------------------------------------------------------
if ! git remote get-url upstream >/dev/null 2>&1; then
  say "adicionando remote upstream"
  git remote add upstream "$UPSTREAM_URL"
fi
if ! git remote get-url origin >/dev/null 2>&1; then
  say "adicionando remote origin"
  git remote add origin "$ORIGIN_URL"
fi

# --- histórico raso (causa de push rejeitado no passado) -----------------
if [[ "$(git rev-parse --is-shallow-repository)" == "true" ]]; then
  say "repositório raso: completando histórico"
  [[ $DRY_RUN -eq 1 ]] || git fetch --unshallow upstream
fi

# --- estado local ---------------------------------------------------------
if [[ -n "$(git status --porcelain)" ]]; then
  if [[ $DRY_RUN -eq 0 ]]; then
    die "há mudanças não commitadas; commite ou guarde antes de sincronizar"
  fi
  say "aviso: há mudanças não commitadas (ignorado no --dry-run)"
fi

say "buscando $BRANCH do base..."
git fetch --tags --prune upstream
git fetch --prune origin

git rev-parse --verify "origin/$BRANCH" >/dev/null 2>&1 \
  || die "origin/$BRANCH não existe; faça o primeiro push antes"

AHEAD=$(git rev-list --count "origin/$BRANCH..HEAD")
BEHIND=$(git rev-list --count "HEAD..upstream/$BRANCH")
say "estado: $AHEAD commit(s) à frente do origin, $BEHIND atrás do base"

if [[ "$BEHIND" -eq 0 ]]; then
  say "base sem novidades."
  if [[ "$AHEAD" -gt 0 && $DRY_RUN -eq 0 ]]; then
    say "enviando commits locais para origin"
    git push origin "HEAD:$BRANCH"
  fi
  say "sincronizado."
  exit 0
fi

say "novidades no base:"
git --no-pager log --oneline "HEAD..upstream/$BRANCH"

if [[ $DRY_RUN -eq 1 ]]; then
  say "--dry-run: nada foi alterado."
  git --no-pager diff --stat "HEAD...upstream/$BRANCH"
  exit 0
fi

if [[ "$MODE" == "rebase" ]]; then
  say "reaplicando commits locais sobre upstream/$BRANCH"
  if ! git rebase "upstream/$BRANCH"; then
    git rebase --abort || true
    die "conflito no rebase (abortado; repositório intacto)"
  fi
else
  say "fazendo merge de upstream/$BRANCH"
  if ! git merge --no-edit "upstream/$BRANCH"; then
    git merge --abort || true
    die "conflito no merge (abortado; repositório intacto)"
  fi
fi

say "enviando para origin"
git push origin "HEAD:$BRANCH"
git push --tags origin

say "sincronizado. HEAD: $(git log --oneline -1)"
