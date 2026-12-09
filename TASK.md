# TASK: Redesign moderno e elegante do APK (MeuStreamMux Android)
> Created: 2026-12-09 | Updated: 2026-12-09 13:10

## Goal
Modernizar o layout do APK (home, logs e barra de configurações) com visual
moderno/elegante, mantendo comportamento, IDs/estados, polling, WebView e
navegação por foco D-pad/TV. Build do APK via GitHub Actions.

## Plan
- [x] Inspeção: MainActivity.kt, AndroidManifest.xml, res/, build.gradle.kts; ambiente local sem SDK/Gradle — build via Actions
- [x] Redesenhar MainActivity.kt (paleta, cards, tipografia, botões, largura máxima TV)
- [x] Adicionar tema/cores em res/values e atualizar Manifest
- [x] Verificação por diff/parse XML e registro de evidência neste arquivo
- [ ] (Manual) Disparar workflow Build Android APK e baixar APK no Actions

## Log
### 2026-12-09
- `cd ~/streammuxdroid && git status --short` → saida vazia, exit 0 (repo limpo antes da edição).
- `java -version` → openjdk 17.0.21.1; `ls gradlew gradle/wrapper` → No such file or directory (sem wrapper/SDK local); `command -v` → apenas aapt2 do Termux. Decisão: compilar via GitHub Actions (confirmado pelo Wendell).
- Inspeção de MainActivity.kt/Manifest/build.gradle.kts feita (UI 100% programática, sem XML layout).
- `python3 ET.parse(...)` em colors.xml/themes.xml/AndroidManifest.xml → "XML OK ..." x3, py-exit:0.
- Checks de preservação (class, toggle.requestFocus, poll 250/1000, restrição WebView 127.0.0.1:7000, badge online, copy lg/lan, sem Compose) → RESULT PASS, exit:0.
- `git diff --stat` → 2 files changed, 177 insertions(+), 54 deletions(-) + ?? TASK.md/colors.xml/themes.xml; exit 0. Kotlin compilado NÃO verificado localmente (sem SDK) — build via Actions.

## Unverified / Pending
- Build do APK via Actions: NÃO executado ainda nesta tarefa (pendente de push/dispatch manual).
- Aparência em TV/celular: NÃO verificada em dispositivo/emulador (sem screenshot solicitado).

## Errors & Fixes
| Error | Cause | Fix | Evidence |
|-------|-------|-----|----------|

## Current State
Redesign implementado (MainActivity.kt + colors/themes + Manifest), NÃO compilado
localmente. Próximo passo: commit/push e disparar workflow Build Android APK
no Actions para gerar o APK e validar a compilação; depois conferir em
celular/TV (foco D-pad, hero, logs, WebView config).
