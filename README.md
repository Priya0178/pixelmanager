# Pixelmanager

Use one manager per shared Pixeldrain database. Python 3.10+.

    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    cp -n .env.example .env
    nano .env
    python bot.py

Use a separate Telegram bot token, numeric admin IDs separated by spaces, and
the same MongoDB URI and database as the leech uploader. Allow this server
access to MongoDB. The manager needs read, update and createIndex permissions.
No Pixeldrain key is required. Keep .env and the local index private.

In the manager's private chat use /status, /stats, /issues 1, /lookup followed
by the Telegram file_unique_id, /sync for full reconciliation or /check to
queue known IDs. Wait for initial sync before looking up files.

The leech bot writes uploads keyed by Telegram file_unique_id. This manager
updates available and pixel_health in place, leaving pixel_content reservations
alone. Filter bots should read uploads by _id with provider=pixeldrain and
available=true. Build https://pixeldrain.com/u/{pixeldrain_id} for the viewer.
Multiple Telegram IDs may reference one remote file. Stats group by remote ID
and count only available mapped files, not the entire account.

SQLite is a local cache. New uploads sync every minute with two minutes of
overlap. Full sync runs at startup and daily. Keep server clocks synchronized.
Checks request public metadata for up to 100 IDs per batch, with a default
three-second gap and daily checks. Two missing responses at least ten minutes
apart mark a file unavailable. Hash mismatch and blocked files are disabled
immediately. IP restrictions and API failures do not invalidate mappings.
Metadata checks cannot guarantee downloads on every network or extend expiry.
No files are deleted or uploaded by this manager.

Tests use mongomock. Run pip install mongomock then python -m unittest discover -s testing.
