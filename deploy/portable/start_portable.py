"""Open the Windows browser only after the local web server starts listening."""

import os
import socket
import sys

import uvicorn


HOST = "127.0.0.1"
PORT = 8000
URL = f"http://{HOST}:{PORT}/"


class PortableServer(uvicorn.Server):
    async def startup(self, sockets=None):
        await super().startup(sockets=sockets)
        if not self.started:
            return
        print(f"Ready. Open {URL} if the browser does not appear.")
        try:
            os.startfile(URL)
        except OSError as exc:
            print(f"Could not open the default browser: {exc}", file=sys.stderr)
            print(f"Open {URL} manually.")


def main():
    # Reserve the port before importing app_web, which starts the job worker.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        try:
            listener.bind((HOST, PORT))
        except OSError as exc:
            raise SystemExit(
                f"Port {PORT} is unavailable. If toolReadJson is already running, "
                f"open {URL} or stop the previous instance with Ctrl+C.\n{exc}"
            ) from None
        print("Loading the application and data libraries...")
        config = uvicorn.Config("app_web:app", host=HOST, port=PORT, workers=1, access_log=False)
        PortableServer(config).run(sockets=[listener])


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
