# hookspool

Puffert GitHub-Webhooks, solange das Ziel (Tekton auf dem Build-Server) aus ist, und stellt sie danach zu.

```
GitHub ─▶ :8080 hookspool ─▶ EventListener
              │
              └─ :8081 Live-Oberfläche (nur intern)
```

## Verhalten der App

- Prüft `X-Hub-Signature-256`, speichert den Hook in SQLite und antwortet mit `202`.
- Stellt Body und GitHub-Header unverändert zu, ältester zuerst.
- Ziel nicht erreichbar: wachsende Wartezeit von 10 s bis 2 min, die Reihenfolge bleibt.
- 3xx, 5xx und 404/408/425/429: Der einzelne Hook wird später wiederholt.
- Übrige 4xx: Der Hook wird verworfen, weil Warten nichts ändert (z. B. falsche Signatur).
- Offene Hooks verfallen nach 72 h, erledigte werden nach 7 Tagen gelöscht.

## Oberfläche

Warteschlange und Verlauf live per WebSocket, Details mit Headern und Payload, **Erneut zustellen**,
**Verwerfen** und **Jetzt versuchen**. Es gibt **keinen Login**: Port 8081 gehört nicht ins Internet.
Zugriffe sind auf die Hostnamen in `UI_HOSTS` beschränkt, Cross-Site-Anfragen werden abgelehnt.

## Konfiguration

| Variable | Vorgabe | Bedeutung |
|---|---|---|
| `TARGET_URL` | – (Pflicht) | Ziel der Zustellung |
| `TARGET_HOST` | leer | abweichender `Host`-Header |
| `SECRETS_DIR` | `/secrets` | jede Datei darin ist ein gültiges Webhook-Secret |
| `DB_PATH` | `/data/hookspool.db` | SQLite-Datei |
| `HOOK_ADDR` / `UI_ADDR` | `:8080` / `:8081` | Ports |
| `UI_HOSTS` | `localhost,127.0.0.1` | erlaubte Hostnamen der Oberfläche |
| `MAX_QUEUE` | `2000` | offene Hooks, danach `503` |
| `MAX_BODY_BYTES` | `5242880` | größter Body |
| `MAX_AGE` / `KEEP_FINISHED` | `72h` / `168h` | Verfall und Aufbewahrung |
| `FORWARD_TIMEOUT` / `FORWARD_GAP` | `30s` / `200ms` | Zustellung |
| `TZ` | UTC | Zeitzone der Anzeige, z. B. `Europe/Berlin` |

## Entwickeln

```sh
go test -race ./...
go tool templ generate   # nach Änderungen an internal/ui/views.templ, Ergebnis mit einchecken

mkdir -p dev/secrets && echo test > dev/secrets/secretToken
TARGET_URL=http://localhost:9999 SECRETS_DIR=dev/secrets DB_PATH=dev/queue.db go run ./cmd/hookspool
# Oberfläche: http://localhost:8081
```

## Deployment

Helm-Chart, ArgoCD-Application und Umschalt-Anleitung stehen in `argocd-services` unter `apps/hookspool`.
Hier liegt nur `deploy/values.yaml` mit dem Image-Digest, die ArgoCD als zweite Quelle liest.

## Release

Ein Push auf `main` startet die Tekton-Pipeline `hookspool-release` (Repo `argocd-services`):
Tests, dann Multi-Arch-Image (amd64, arm64) nach `ghcr.io/samtv12345/hookspool` mit den Tags `<commit>` und `latest`.
Zum Schluss traegt die Pipeline den Digest in `deploy/values.yaml` ein und committet mit `[skip ci]`,
ArgoCD rollt ihn aus. Vor dem naechsten eigenen Push also `git pull --rebase`.
