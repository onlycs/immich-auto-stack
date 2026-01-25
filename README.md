# Immich Auto Stack

* This repository syncs with the current latest `openapi.json` from the Immich servers every 14 days
* In the event that a workflow fails (typecheck fails), I get emailed AND my Immich instance no longer works
* So be fairly certain that this project stays up-to-date ish (take that abandonware)

Also, I removed cron. Your options, then, are:

1. Use Kuberenetes
2. Run a cron job on your host to do a `docker run`
3. [ofelia](https://github.com/mcuadros/ofelia) or something? idk.
