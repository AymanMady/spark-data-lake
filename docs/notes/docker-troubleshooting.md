# Docker troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `port is already allocated` | another service on the port | change the host port in `.env` |
| container restarts in a loop | bad config or missing env var | `docker compose logs <service>` |
| database "does not exist" | volume created before an env change | `docker compose down -v` then up |
| permission denied on mounted files | UID mismatch | set `user:` or fix ownership |
| out of memory (exit 137) | memory limit too low | raise Docker's memory or the service limit |
| changes in code not visible | image not rebuilt | `docker compose up -d --build` |

Useful commands:

```bash
docker compose ps
docker compose logs -f --tail=100 <service>
docker compose exec <service> sh
docker system df        # disk usage
```
