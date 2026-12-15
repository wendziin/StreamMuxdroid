# TASK: Melhorar busca/resultados de fontes (port seletivo do upstream darkk2493)
> Created: 2026-12-15 | Updated: 2026-12-15 20:40

## Goal
Comparar `wendziin/StreamMuxdroid` com `darkk2493/MeuStreamMux-Android`, diagnosticar o que faz o
darkk2493 entregar melhores resultados de busca de fontes/vídeo e aplicar no StreamMuxdroid apenas
as melhorias de obtenção/filtragem/ordenação de resultados, preservando intactos player, sincronia
de áudio, buffer e demais melhorias locais. Depois, buildar via GitHub Actions e baixar o APK.

## Diagnóstico (darkk2493 f3ef188 vs wendziin a985308)
- `git fetch upstream` → `992a89c..f3ef188 main -> upstream/main` (exit 0). O delta é o commit
  `f3ef188` (15/12), com `server.mjs` +4270/-3098 e `configure.html` 12 linhas.
- Busca/ranking do darkk2493 é mais evoluída:
  1. `catalogTitle()` consulta metadados oficiais (Cinemeta/addons) e usa título/aliases em `rank()`.
  2. `compatibleTitles()` + `episodeIdentity/episodeConflict/sequelMarkers`: valida título, temporada,
     episódio e sequências antes de parear vídeo e áudio (evita pares errados e libera os certos).
  3. `externalReleaseMetadata/editionMetadata/editionAffinity`: detecta corte (extended/unrated/etc.),
     fonte regional e provedor/mídia/grupo, rejeita mistura de edições incompatíveis e prioriza
     lançamentos limpos/afins.
  4. `rank()` restringe vídeo a 1080p/2160p e ordena por `compareRankedVideos` (tier, confiança de
     duração, tamanho, HDR/color, vídeo direto, diferença).
  5. `streamOptions()` final: exclui CAM/TS/TC/SD (`finalCardEligible`), deduplica arquivos
     (`sameVideoFile`), equilíbrio 2x4K + 2x1080 (`balancedFinalCards`) e diversidade de provedores
     de áudio (`audioProviderTarget`).
  6. Parsing de resultados: descarta streams informativos (Discord) e torrents/pendências; detecta
     áudio PT-BR por descrição/`pt-BR group`/dubladores e fontes brasileiras (FenixHub, Brasil RD,
     Froststream etc.); preserva query string do manifest (`addonStreamURL`).
- O que foi preservado do wendziin: player/HLS, `audioAdjustment`, `measurePairSync`, cache de
  sincronia, tolerância de duração local (15–45s), frames compatíveis, fallback `und` como PT-BR,
  scheduler de sondagem com resposta antecipada, buffer e configuração de fontes manuais (`sources`).

## Plan
- [x] Comparar upstream f3ef188 com o repo local e mapear funções de busca/ranking
- [x] Portar helpers de título/episódio/edição e novo `rank()` adaptado ao repo local
- [x] Portar seleção de cartões (`streamOptions`, `finalCardEligible`, `balancedFinalCards`)
- [x] Portar melhorias de parsing/ordenação em `findSources` e texto do perfil no configure.html
- [x] Validar sintaxe e funções isoladas
- [x] Commit, push, disparar workflow e baixar APK para armazenamento interno

## Log
### 2026-12-15
- `cd ~/MeuStreamMux-Android && git fetch upstream --prune` → `992a89c..f3ef188 main -> upstream/main`, exit 0.
- `git diff --stat 992a89c f3ef188` → `configure.html 12 +-`, `server.mjs 7324 +-`, `scripts/check-engine.cjs 32 +`; exit 0.
- `python3 ~/scratchpad/patch_streammux.py` → `patched ok`, exit 0; `git diff --stat` → `configure.html 2 +-`, `server.mjs 501 +-` (427 inserções, 76 remoções).
- `node --check app/src/main/assets/server.mjs` → exit 0 (sem erro de sintaxe).
- `node ~/scratchpad/test-search-port.cjs` → 6/6 ok:
  `rank only uses 1080/2160 videos`, `720p source excluded`, `different episodes do not pair`,
  `CAM release excluded from final cards`, `balanced cards 2x2160 + 2x1080`, `editionMetadata detects cut and medium`; `ALL TESTS PASSED`, exit 0.
- `git commit` → `2673a8f Portar melhorias de busca e ranking de fontes do upstream`; `git push origin main` → `a985308..2673a8f main -> main`, push-exit:0.
- `gh workflow run build-apk.yml -f architecture=universal -f distribution=preview` → run `https://github.com/wendziin/StreamMuxdroid/actions/runs/49676441729`, headSha `2673a8f`.
- `gh run watch 49676441729 --exit-status` → `✓ apk in 2m46s`, `✓ Assemble and verify APK`, `status: completed`, `conclusion: success`, watch-exit:0.
- `gh run download 49676441729` → `MeuStreamMux-v1.2.0-universal-preview.apk` (150.163.136 bytes); artifact sha256 `27447abe764852b3095bccf2c5e8f9ca7216fb47421aa2fecbf47f94ca4456b6`.
- Cópia para armazenamento interno: `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-busca-fontes.apk` (144M, sha256 idêntico ao artifact), exit 0.

## Unverified / Pending
- Execução real no aparelho com suas fontes (addons Debrid/fontes de áudio) não testada localmente — verificar no APK gerado.
- Sem SDK/Gradle local; build feito via GitHub Actions.

## Errors & Fixes
| Error | Cause | Fix | Evidence |
|-------|-------|-----|----------|
| Patch inicial não aplicou (`AssertionError: 0`) | leitura Python normalizou CRLF para LF | patch feito sobre texto normalizado e regravado com CRLF | `patched ok`, `node --check` exit 0 |
| Harness de teste sem `cardSyncStates` | constante não incluída na extração do teste | incluída na lista de constantes | `ALL TESTS PASSED`, exit 0 |

## Current State
CONCLUÍDO e verificado no Actions: commit `2673a8f` pushado, run `49676441729` success
(2m46s, `Assemble and verify APK` OK), APK baixado com SHA-256 conferido e copiado para
`/storage/emulated/0/Download/MeuStreamMux-v1.2.0-universal-preview-busca-fontes.apk` (144M).
Player, sincronia de áudio, buffer e scheduler de sondagem locais preservados. Falta apenas a
validação funcional no aparelho com as suas fontes reais (comparar a lista de resultados e a reprodução).
