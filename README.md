# Digest

Petit outil personnel qui récupère chaque heure les nouveaux posts d'une source
configurée et les transfère, texte et images, vers une conversation Telegram.

## Configuration

- `config.toml` : les réglages généraux (fréquence, nombre de posts, heures silencieuses…).
- La source suivie, le scraper et les filtres se trouvent dans une configuration privée,
  hors du repo :
  - le secret GitHub `PRIVATE_CONFIG` en production ;
  - un fichier `private.toml` en local (ignoré par Git).
- Les autres secrets à définir sont `APIFY_TOKEN`, `TELEGRAM_BOT_TOKEN` et `TELEGRAM_CHAT_ID`.
- L'état (posts déjà vus, file d'attente) est conservé dans le cache GitHub Actions.

## Exécution

Le workflow `Digest` est déclenché toutes les heures (`workflow_dispatch`).

```bash
python digest.py --dry-run --no-state --from-file tests/sample_items.json
```
