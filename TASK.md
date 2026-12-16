# TASK: Melhorar busca/resultados de fontes (port seletivo do upstream darkk2493)
> Created: 2026-12-15 | Updated: 2026-12-16 00:55

## Goal
Comparar `wendziin/StreamMuxdroid` com `darkk2493/MeuStreamMux-Android`, diagnosticar o que faz o
darkk2493 entregar melhores resultados de busca de fontes/vídeo e aplicar no StreamMuxdroid apenas
as melhorias de obtenção/filtragem/ordenação de resultados, preservando intactos player, sincronia
de áudio, buffer e demais melhorias locais. Depois, buildar via GitHub Actions e baixar o APK.
Em 2026-12-16: garantir compatibilidade com os addons reais do painel `192.168.0.4:7000` e incluir
o addon de áudio Sessao-Fechada CineBiel.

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

## Diagnóstico da compatibilidade com os addons do painel (2026-12-16)
- Painel `192.168.0.4:7000/api/config`: 11 addons (6 vídeo: Torrentio, Comet, AIOStreams/Meteor,
  StremThruTorz, Plavio, MediaFusion; 5 áudio: FenixFlix, Froststream, Bestcine, BrasilRD, CineTorrent)
  + Sessao-Fechada CineBiel adicionado como `audio` (12 ativos).
- Causas da falta de compatibilidade no parser local (herdado de antes do port):
  1. Aceitação exigia `announcedCached` ou reserva direta; BrasilRD (URL `/resolve/torbox/...` sem
     marcador de cache) era 100% descartado.
  2. `cachedDebridVideo` só era verdadeiro com `[TB+]`/`torbox` no rótulo/URL; AIOStreams/Meteor
     (`[TB🌩️]`) caía como `audioReserve` e, com cota, quase não era sondado.
  3. `candidateQuota` total=6 para 11+ addons dava `quota=0` aos addons do fim da lista
     (Bestcine, Plavio, BrasilRD, CineTorrent, MediaFusion) → `queue.pending` vazio.
  4. `episodeIdentity` não reconhecia `T01·E01` (Froststream/Bestcine) e `1ª Temporada`; FenixFlix
     usa `behaviorHints.filename = "1080p"` (só resolução), poluindo `seriesIdentity`.
  5. Fontes de áudio não deviam virar vídeo (`audioDonor`); o filtro antigo permitia (ex.: CineBiel
     com `/torbox/` na URL).
- Limitações dos próprios addons (não do parser):
  - CineTorrent retorna `{"streams":[]}` para os títulos testados e, nos títulos do catálogo dele,
    retorna apenas `infoHash` sem `url` (torrent cru) — o app não tem player torrent e ignora.
  - Bestcine tem streams P2P sem `url` (42/99 no filme, 31/84 na série), também ignorados.

## Plan
- [x] Comparar upstream f3ef188 com o repo local e mapear funções de busca/ranking
- [x] Portar helpers de título/episódio/edição e novo `rank()` adaptado ao repo local
- [x] Portar seleção de cartões (`streamOptions`, `finalCardEligible`, `balancedFinalCards`)
- [x] Portar melhorias de parsing/ordenação em `findSources` e texto do perfil no configure.html
- [x] Validar sintaxe e funções isoladas
- [x] Commit, push, disparar workflow e baixar APK para armazenamento interno
- [x] Acessar painel real, mapear os 11 addons e diagnosticar incompatibilidades do parser
- [x] Corrigir aceitação/classificação, cota por addon, identidade de episódio e CineBiel
- [x] Validar com harness nos streams reais dos 12 addons
- [x] Adicionar Sessao-Fechada CineBiel como fonte `audio` no painel
- [x] Commit, push, buildar APK no Actions e baixar para armazenamento interno
- [x] Diagnosticar logs do aparelho (Pinocchio tt4593060 sem pares e tol=%.1fs) e corrigir rejeicao de edicao regional
- [x] Buildar APK v2 com a correcao de edicao e baixar para armazenamento interno
- [x] Alinhar resposta antecipada ao upstream (esperar ready ou 3x 4K + 4 provedores de audio, sem cortar sondagens em 3 pares)
- [x] Enfileirar todos os candidatos por addon como o upstream (fila completa + mix 4K/1080 + audios; largeLimit 8)
- [x] Buildar APK final no Actions e baixar para armazenamento interno
- [x] Portar o agendamento de sondagens do darkk (mixResolutions 4K/1080 + round-robin por addon) e gerar APK mix-4k-1080
- [x] Validar APK mix-4k-1080 no aparelho (usuário confirmou "deu tudo certo" com log dos 12 addons)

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

### 2026-12-16
- `curl http://192.168.0.4:7000/api/config` → HTTP 200, 7209 bytes, 11 sources (6 video, 5 audio), language pt-BR.
- Manifests/streams reais consultados dos 11 addons + CineBiel (`https://cinebiel.duckdns.org/u/4cwK8EsCUd17bwcNRp87iKuN/manifest.json`): formato de cada um catalogado no diagnóstico acima.
- `python3 ~/scratchpad/patch_compat.py` → `patched ok 172036 49851`, exit 0 (`server.mjs`: aceitação estilo upstream, `audioDonor` exclui áudio de vídeo, cota mínima 2 por addon com 12 fontes, `extraFullHD` limitado, `episodeIdentity` aceita `T01 EP01`/`T01·E01`/`S01 E01`/`1ª Temporada`, `seriesIdentity` ignora filename só de resolução e usa `s1e1` da URL, CineBiel em `brazilianAddon`/`addonRole` e `configure.html` sourceRole).
- Ajuste extra: `seriesIdentity` passou a usar episódio numerado da URL quando o título é pacote de temporada (`s1e1` do BrasilRD) — `seriesIdentity url episode patched`, exit 0.
- `node --check app/src/main/assets/server.mjs` → exit 0 (NODE_CHECK_OK).
- `node ~/scratchpad/test-search-port.cjs` → `ALL TESTS PASSED`, exit 0 (6/6).
- `node ~/scratchpad/test-addon-compat.cjs` (streams reais, filme tt0816692 e série tt0903747:1:1):
  `42/42 checks ok`, `ALL COMPAT TESTS PASSED`, exit 0.
  Aceitos/total por addon (filme): Torrentio 14/15, Comet 10/10, AIOStreams/Meteor 381/381,
  FenixFlix 13/13, Froststream 9/9, StremThruTorz 409/409, Bestcine 57/99 (42 sem url P2P),
  Plavio 10/10, BrasilRD 8/8, CineTorrent 0/0, MediaFusion 6/6, CineBiel 8/8.
  Série: Torrentio 7/9, Comet 10/10, Meteor 171/171, FenixFlix 1/1, Froststream 3/3,
  StremThruTorz 177/177, Bestcine 53/84 (31 sem url P2P), Plavio 4/4, BrasilRD 5/5,
  CineTorrent 0/0, MediaFusion 4/4, CineBiel 6/6.
- CineTorrent: `/catalog/movie/top_movies.json` 200 34376 bytes; `/stream/movie/tt7126948.json`
  → streams só com `infoHash`, sem `url`; `/stream/movie/tt0816692.json` → `{"streams":[]}`.
- `POST http://192.168.0.4:7000/api/config` (inclui CineBiel `role=audio`, id `f8062377523d870fadc3d65bfa33d742`) → `HTTP 200`; GET seguinte → `addons: 12 sources: 12`, `CineBiel in addons: True`, exit 0.
- `git commit` → `82c1456 Garantir compatibilidade com os addons do painel e CineBiel`; `git push origin main` → `e486d0a..82c1456 main -> main`, push exit 0.
- `gh workflow run build-apk.yml -f architecture=universal -f distribution=preview` → run `https://github.com/wendziin/StreamMuxdroid/actions/runs/49689702551`, headSha `82c1456`.
- `gh run watch 49689702551 --exit-status` → `✓ apk in 2m16s`, `✓ Assemble and verify APK`, `status: completed`, `conclusion: success`, WATCH_EXIT:0.
- `gh run download 49689702551` → `MeuStreamMux-v1.2.0-universal-preview.apk` (150.163.456 bytes), `ARTIFACT_SHA=10dcc5cf720c6eea00999e60054bdc5f5e71d8ac2c3615c0ce4263948fa0b271`.
- Cópia para armazenamento interno: `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-compat-addons.apk` (144M) + `.sha256`; `sha256sum` do arquivo copiado = `10dcc5cf720c6eea00999e60054bdc5f5e71d8ac2c3615c0ce4263948fa0b271` (idêntico ao artifact), exit 0.
- Teste no aparelho (log colado pelo usuario): série tt7441658:1:150 → 122 resultados, 26 sondados, 88 pares, `HTTP 200 em 9939 ms`, busca completa em 40080 ms; filme tt4593060 (Pinocchio 2022) → `[rank-diag] ... videos=2 audios=3 ... rejeicoes: duracao=3 ... edicao=3 ... tol=%.1fs 31.54` → 0 pares; formato `tol=%.1fs` inválido no console.log.
- Diagnóstico dos streams reais do tt4593060 (`node ~/scratchpad/diag_probe_hash.cjs`):vídeo StremThru/Comet com `regional=true` (rótulo `iTA-ENG`/`Latino`/`ThePirateBay`) e áudio BrasilRD/CineBiel `cut="" regional=false`; durações 6308.8s (correto, 1h45m) vs 7065.5s/7299s de versões erradas. O filtro rejeitava `!native && (videoEdition.regional || audioEdition.regional || cut !== cut)`, bloqueando par correto de mesma duração só por rótulo regional.
- Patch em `server.mjs`: rejeita edição apenas quando os DOIS lados declaram cortes diferentes (`videoEdition.cut && audioEdition.cut && cut !== cut`); `regional` deixou de bloquear; `[rank-diag]` trocado para `tol=%ss` com `toFixed(1)`.
- `node --check app/src/main/assets/server.mjs` → exit 0 (NODE_CHECK_OK).
- `node ~/scratchpad/test-rank-edition.cjs` → `ALL EDITION TESTS PASSED`, exit 0: regional `iTA-ENG` pareia com PT-BR mesma duração; corte extended x theatrical rejeitado; corte declarado só de um lado permitido com duração igual; duração divergente rejeitada; log `tol=31.5s`.
- `node ~/scratchpad/test-search-port.cjs` → `ALL TESTS PASSED`, exit 0 (6/6).

- `git commit` → `43264d4 Corrigir rejeicao de edicao regional no pareamento e log rank-diag`; `git push origin main` → `dcfd3e3..43264d4 main -> main`, push exit 0.
- `gh workflow run build-apk.yml -f architecture=universal -f distribution=preview` → run `49693678583`, headSha `43264d4`; `gh run watch 49693678583 --exit-status` → `✓ apk in 2m0s`, `WATCH_EXIT:0`, `conclusion: success`.
- APK v2 baixado (`150163568` bytes, sha256 `1569f2060d4b0d79e9ca4be8432af625f56054d2f0de00107c7732b6d7760be4`) e copiado para `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-fix-edicao.apk` (144M) + `.sha256` com sha256 idêntico ao artifact.
- Consulta ao painel após a correção: `GET /a/[token]/stream/movie/tt4593060.json` → HTTP 200 com **14 streams** (1080p/4K variados).
- Log do APK do darkk (colado pelo usuário) para `tt4593060`: selecionou TODOS os resultados por addon (Torrentio 6, Froststream 8, FenixFlix 10, BrasilRD 5, MediaFusion 2, Plavio 7, Bestcine 26, Meteor 19, StremThru 35, Comet 10, CineBiel 1), `[stream] ... prazo de 22000 ms atingido com 20 pares parciais`, `HTTP 200 em 22057 ms`. O seu APK selecionava ~2 por addon (cota local) e respondia 2s após o primeiro par visível (2 cartões).
- Patch 1 em `server.mjs` (commit `293a513`): `early4KTarget = 3`; removido corte de sondagens em 3 pares; `onProgress(pairs, ready)` com `ready = upstreamCount === queues.length && !active && filas vazias`; removido `finish()` prematuro; endpoint `/stream` responde só com `ready` ou `complete` (3x 4K + 4 provedores de áudio), limite `responseTimeout` 25s. `gh workflow run build-apk.yml ...` → run `49695566592`, headSha `293a513`, `conclusion: success` (não baixado, superado pelo patch 2).
- Patch 2 em `server.mjs` (commit `bd93f2f`): fila de cada addon passa a enfileirar todos os candidatos (`mixResolutions(videos) + videos + audios`, como o upstream); `settings.candidateQuota` vira cap opcional; `largeLimit` de 3 para 8; pump finaliza quando não há `readyCandidates` e nada ativo com todos os addons carregados.
- `node --check app/src/main/assets/server.mjs` → exit 0 (NODE_CHECK_OK); `node ~/scratchpad/test-search-port.cjs` → `ALL TESTS PASSED` exit 0; `node ~/scratchpad/test-rank-edition.cjs` → `ALL EDITION TESTS PASSED` exit 0.
- `gh workflow run build-apk.yml -f architecture=universal -f distribution=preview` → run `49696886404`, headSha `bd93f2f`; `gh run watch 49696886404 --exit-status` → `WATCH_EXIT:0`, `conclusion: success`, `Assemble and verify APK` OK.
- APK final baixado (`150163032` bytes, sha256 `11b3320d4a5a18fbb4bf0b6d5670c1b1d6591b1bb0ef7f7ab6f8fb49ce25c22f`) e copiado para `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-resultados-completos.apk` (144M) + `.sha256`; `sha256sum` do arquivo copiado idêntico ao artifact, exit 0.
- Verificação no repo público `darkk2493/MeuStreamMux-Android` (`app/src/main/assets/server.mjs`, sha256 `d17c7427b83967eeeee0d01b11db7e5f0c64d1ab20bb217985f65a72c5633cae`, idêntico ao `upstream_latest_server.mjs`): `queue.pending = [leadingProxy, ...mixResolutions(videos.sort(videoProbeOrder)), ...videos, ...audios.sort(audioProbeOrder)]` e pump `while (active < probeBatchSize)` escolhendo fila por `attempts` crescente com `preferAudio = dispatched % 3 === 1`. Isso intercala 4K/1080 desde as primeiras sondagens.
- Diagnóstico do log novo do usuário (`tt4593060`): painel confirmado em `profile={'mode':'default','maxGB':None}` (2x4K + 2x1080); a resposta em 25s tinha só 4K porque o pump local antigo priorizava `cachePriority`/4K e deixava os 1080p para depois (183 pares totais só apareceram após o prazo).
- Patch no `server.mjs` (commit `8099ce2`): removida a ordem local de prioridade e o `largeLimit`, portados `videoProbeOrder`, `audioProbeOrder`, fila `mixResolutions` e pump round-robin por `queue.attempts` com `preferAudio` a cada 3 sondagens, mantendo filtro de clipes, quarentena, papéis manuais e early response.
- `node --check app/src/main/assets/server.mjs` → exit 0 (NODE_CHECK_OK); `test-search-port.cjs` → `ALL TESTS PASSED` exit 0; `test-rank-edition.cjs` → `ALL EDITION TESTS PASSED` exit 0; `test-addon-compat.cjs` → `42/42 checks ok`, `ALL COMPAT TESTS PASSED` exit 0.
- Simulação com streams reais do `tt4593060` (Torrentio 4k=4/1080=2, Comet 4k=3/1080=3, Meteor 4k=4/1080=11, StremThru 4k=8/1080=19, Plavio 4k=1/1080=3, MediaFusion 4k=3/1080=0): primeiras 28 sondagens = 17 de 4K, 11 de 1080; o primeiro 1080 entra na 7ª sondagem.
- `gh workflow run build-apk.yml -f architecture=universal -f distribution=preview` → run `49701837865`, headSha `8099ce2`; `gh run watch 49701837865 --exit-status` → `WATCH_EXIT:0`, `conclusion: success`, `Assemble and verify APK` OK.
- APK baixado (`150162068` bytes, sha256 `981fcf8409c7f67bd8194052400ff6b290afd9512291be88a7d11f753972aed2`) e copiado para `~/storage/downloads/MeuStreamMux-v1.2.0-universal-preview-mix-4k-1080.apk` (144M) + `.sha256`; `sha256sum` idêntico ao artifact, exit 0.
- Teste no aparelho do APK `mix-4k-1080` (relato do usuário: "otimo testei o apk novo e deu tudo certo"; log colado): `[fontes]` mostra os 12 addons com papéis corretos (torrentio/comet/meteor/stremthru/plavio/mediafusion=video; fenix/frost/bestcine/brasilrd/cinetorrent/cinebiel=audio); `[addon]` retorna HTTP 200 de todos ([torrentio 8 res/6 sel, comet 10/10, meteor 20/19, stremthru 35/35, mediafusion 3/2, plavio 7/7, fenix 10/10, frost 8/8, brasilrd 5/5, bestcine 21/18, cinebiel 1/1, cinetorrent 0/0]); sondagens detectam durações corretas (6308.7s, 7301.7s p/ versão estendida, 7299.1s Plavio) em todos os addons; `[stream] movie/tt4593060 HTTP 200 em 16522 ms`; `rank-diag` intermediário (`videos=1 audios=4 -> 0 pares`) ocorreu durante a sondagem e não impediu a resposta final com pares. Exit code indisponível (log de UI Android).
## Unverified / Pending
- Execução real no aparelho com os 12 addons (incluindo CineBiel): validada em 2026-12-16 pelo teste do usuário no APK mix-4k-1080 (relato + log), sem contagem exata de cartões 4K/1080 no log colado.
- CineTorrent retorna apenas `infoHash` sem URL / vazio para alguns títulos (limitação do addon; não há player torrent no app).
- Bestcine P2P retorna streams sem `url` (limitação do addon).
- Sem SDK/Gradle local; build feito via GitHub Actions.

## Errors & Fixes
| Error | Cause | Fix | Evidence |
|-------|-------|-----|----------|
| Patch inicial não aplicou (`AssertionError: 0`) | leitura Python normalizou CRLF para LF | patch feito sobre texto normalizado e regravado com CRLF | `patched ok`, `node --check` exit 0 |
| Harness de teste sem `cardSyncStates` | constante não incluída na extração do teste | incluída na lista de constantes | `ALL TESTS PASSED`, exit 0 |
| Harness de compatibilidade `undefined.test` | constantes regex não retornadas pelo `new Function` | constNames incluídas no retorno | `42/42 checks ok`, exit 0 |
| Plavio timeout 20s no harness | addon lento (>20s naquela consulta) | timeout do teste para 45s | `Plavio 10/10` aceito, exit 0 |
| BrasilRD série `number=null` no teste | título é pacote `1ª Temporada`; episódio está no path `/s1e1/` | `seriesIdentity` usa episódio numerado da URL | `BrasilRD: seriesIdentity detecta T01 E01`, `42/42` exit 0 |
| `configure.html` diff de 1686 linhas | patch gravou CRLF em arquivo LF | arquivo regravado em LF | `HEAD configure CR count: 0`, `WORK configure CR count: 0` |
| CineTorrent sem resultados | addon devolve `{streams:[]}` ou streams só com `infoHash` sem `url` | nada a corrigir no app; documentado como limitação | `/stream/movie/tt7126948.json` 200 com `infoHash` sem `url` |
| Filme tt4593060 com 0 pares (`edicao=2/3`) | `rank()` rejeitava par não nativo se qualquer lado tivesse `regional=true` (ex.: `iTA-ENG`, `Latino`, tracker ThePirateBay) | rejeita só corte quando ambos os lados declaram corte diferente | `test-rank-edition`: regional + PT-BR mesma duração pareia; `ALL EDITION TESTS PASSED` |
| `[rank-diag] ... tol=%.1fs 31.54` | Node `console.log` não suporta `%.1f` | formato `tol=%ss` com `.toFixed(1)` | saída do teste: `tol=31.5s` |

## Current State
Port de busca/ranking do upstream concluído e verificado anteriormente no Actions (run 49676441729,
APK `MeuStreamMux-v1.2.0-universal-preview-busca-fontes.apk` em Download). Em 2026-12-16 foi feita a
rodada de compatibilidade com os 12 addons do painel: parser corrigido (aceitação, `audioDonor`,
cota mínima por addon, episódio `T01·E01`/`T01 EP01`/pacote com `s1e1`), CineBiel adicionado como
fonte `audio` no painel (`HTTP 200`, 12/12 fontes) e validado localmente com `node --check` +
`6/6` testes + `42/42` checks com streams reais. Player, sincronia de áudio, buffer e scheduler de
sondagem locais preservados. Build desta rodada concluído e verificado no Actions: run `49689702551` success (2m16s), APK copiado para `/storage/emulated/0/Download/MeuStreamMux-v1.2.0-universal-preview-compat-addons.apk` (144M, SHA-256 `10dcc5cf720c6eea00999e60054bdc5f5e71d8ac2c3615c0ce4263948fa0b271`). Em 2026-12-16 (pós-teste no aparelho): corrigida rejeição indevida de edição regional no `rank()` (filme tt4593060 voltou a poder parear vídeo/áudio de mesma duração) e o formato do `[rank-diag]`; validado com `node --check`, `6/6` testes de busca e `6/6` testes de edição. Builds v2 (`49693678583`) e final (`49696886404`) success; APK final `MeuStreamMux-v1.2.0-universal-preview-resultados-completos.apk` copiado para Download (144M, SHA-256 `11b3320d4a5a18fbb4bf0b6d5670c1b1d6591b1bb0ef7f7ab6f8fb49ce25c22f`). Fila completa de candidatos e resposta antecipada alinhadas ao darkk; validado com `node --check`, `6/6` testes de busca e `6/6` de edição. Em 2026-12-16 (pós-log de só 4K): diagnóstico confirmado no repo do darkk e pump portado em `8099ce2`; build `49701837865` success e APK `MeuStreamMux-v1.2.0-universal-preview-mix-4k-1080.apk` copiado para Download (144M, SHA-256 `981fcf8409c7f67bd8194052400ff6b290afd9512291be88a7d11f753972aed2`). Validado no aparelho pelo usuário em 2026-12-16 ("deu tudo certo") com log dos 12 addons respondendo e `HTTP 200 em 16522 ms` para `tt4593060`. Tarefa concluída.
