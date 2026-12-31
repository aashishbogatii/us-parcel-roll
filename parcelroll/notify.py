"""Push notifications through ntfy to the topic NTFY_TOPIC (.env); nothing is sent without it."""

import os
import threading

import requests

SERVER = "https://ntfy.sh"


def send(title, message, priority="default", tags=""):
    """Post in the background; a failed notification never stops a run."""
    topic = os.environ.get("NTFY_TOPIC")
    if not topic:
        return None

    def post():
        try:
            requests.post(f"{os.environ.get('NTFY_SERVER', SERVER)}/{topic}", data=message.encode("utf-8"), timeout=20,
                          headers={"Title": title.encode("ascii", "replace").decode(), "Priority": priority, "Tags": tags})
        except requests.RequestException:
            pass

    thread = threading.Thread(target=post)
    thread.start()
    return thread
