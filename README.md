# Skyhunter room relay

One Python 3.11+ process forwards Godot multiplayer packets between a player
hosting a fight and up to three guests. No game installation or database is
required on the server. Use a single instance. Restarts end active rooms.

## Run

Install with `python -m pip install -r requirements.txt` in a virtual environment.
Run `python test_rooms.py` for the loopback suite and `python server.py` to serve.
The default port is 8080. Set PORT to override it. Use /health for HTTP health
checks. Render terminates TLS and public game clients use wss://<service>/v1.

## Protocol

The first text message is HOST coop, HOST duel, JOIN coop CODE or JOIN duel CODE.
The relay answers OK CODE ID or a rejection. ID 1 is the host, which receives
ADD and DEL messages for guests. LOCK stops new joins. Only the host can KICK.
Clients send PING every 2.5 seconds and receive PONG. Nine seconds of silence
ends a connection. LEAVE exits immediately. END tells guests their host left.
Each binary message starts with a signed four-byte big-endian destination ID,
replaced by the sender ID on delivery. The host can broadcast to all (0) or
exclude a peer (negative ID). Guests can only send to the host.

Use with trusted players. A code grants access while the room is open.
There is no account authentication. Traffic passes through the service.
Rooms expire after two hours or when the host leaves. The relay does not
persist match state or log packet contents. Keep game versions in sync.

Run `python test_rooms.py wss://<service>/v1` to check a deployed service
with temporary rooms. Deploy on a single Render Python web service with
build command `pip install -r requirements.txt`, start command `python server.py`
and health check path `/health`.
