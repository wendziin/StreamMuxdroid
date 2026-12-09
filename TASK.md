# TASK: Redesign moderno e elegante do APK (MeuStreamMux Android)
> Created: 2026-12-09 | Updated: 2026-12-09 13:40

## Goal
Modernizar o layout do APK (home, logs e barra de configurações) com visual
moderno/elegante, mantendo comportamento, IDs/estados, polling, WebView e
navegação por foco D-pad/TV. Build do APK via GitHub Actions.

## Plan
- [x] Inspeção: MainActivity.kt, AndroidManifest.xml, res/, build.gradle.kts; ambiente local sem SDK/Gradle — build via Actions
- [x] Redesenhar MainActivity.kt (paleta, cards, tipografia, botões, largura máxima TV)
- [x] Adicionar tema/cores em res/values e atualizar Manifest
- [x] Verificação por diff/parse XML e registro de evidência neste arquivo
- [x] (Manual) Disparar workflow Build Android APK e baixar APK no Actions

## Log
### 2026-12-09
- `cd ~/streammuxdroid && git status --short` → saida vazia, exit 0 (repo limpo antes da edição).
- `java -version` → openjdk 17.0.21.1; `ls gradlew gradle/wrapper` → No such file or directory (sem wrapper/SDK local); `command -v` → apenas aapt2 do Termux. Decisão: compilar via GitHub Actions (confirmado pelo Wendell).
- Inspeção de MainActivity.kt/Manifest/build.gradle.kts feita (UI 100% programática, sem XML layout).
- `python3 ET.parse(...)` em colors.xml/themes.xml/AndroidManifest.xml → "XML OK ..." x3, py-exit:0.
- Checks de preservação (class, toggle.requestFocus, poll 250/1000, restrição WebView 127.0.0.1:7000, badge online, copy lg/lan, sem Compose) → RESULT PASS, exit:0.
- `git diff --stat` → 2 files changed, 177 insertions(+), 54 deletions(-) + ?? TASK.md/colors.xml/themes.xml; exit 0. Kotlin compilado NÃO verificado localmente (sem SDK) — build via Actions.
- Commit local sem identidade: `fatal: unable to auto-detect email address`, exit 128 → corrigido com `git config user.name Wendz` + email noreply e commit `02dbd2d Redesign moderno e elegante da tela inicial`, commit-exit:0, 5 files changed.
- `git push origin main` → `8127aca..02dbd2d main -> main`, push-exit:0.
- `gh workflow run build-apk.yml -f architecture=universal -f distribution=preview` → run `https://github.com/wendziin/StreamMuxdroid/actions/runs/48349147274`, dispatch-exit:0.
- `gh run watch 48349147274 --exit-status` → `✓ apk in 2m43s`, `✓ Assemble and verify APK`, watch-exit:0 (apenas avisos de deprecação Node/setup-java).
- `gh run download 48349147274 --dir ~/Downloads-apks` → dl-exit:0; APK 143M.
- `sha256sum` do APK baixado e da cópia em `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-redesign.apk` → `d8b0e949633288fbf141a1855b883f2edb305457d88a273573ccecba3ad3241d` (idêntico ao `.sha256` do artifact).

## Unverified / Pending
- Aparência em TV/celular: NÃO verificada em dispositivo/emulador (instalar o APK baixado e avaliar hero, foco D-pad, logs e WebView de config).

## Errors & Fixes
| Error | Cause | Fix | Evidence |
|-------|-------|-----|----------|
| `fatal: unable to auto-detect email address` no commit | user.name/user.email não configurados no clone | `git config user.name Wendz` + `70618209+wendziin@users.noreply.github.com` (repo-local) | commit `02dbd2d`, commit-exit:0 |

## Current State
CONCLUÍDO e verificado no Actions: commit `02dbd2d` pushado, run 48349147274
`success` (2m43s), artifact baixado e SHA-256 conferido. APK pronto para
instalar em `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-redesign.apk`
(143M, preview — pode coexistir com o oficial). Falta apenas a conferência
visual no aparelho (hero/foco/logs/WebView).
