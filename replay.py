#!/usr/bin/env python3
"""Record MQTT messages to a file and replay them later. Useful for testing IoT pipelines."""

import json
import time
import argparse
import sys
from datetime import datetime
from pathlib import Path

import paho.mqtt.client as mqtt


class Recorder:
    def __init__(self, host, port, topics: list[str], output_file: str, username=None, password=None):
        self.output_file = output_file
        self.topics = topics
        self.count = 0
        self._file = open(output_file, "w")

        self.client = mqtt.Client()
        if username:
            self.client.username_pw_set(username, password)
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.connect(host, port, 60)

    def _on_connect(self, client, userdata, flags, rc):
        print(f"Connected (rc={rc})")
        for topic in self.topics:
            client.subscribe(topic)
            print(f"  Recording: {topic}")

    def _on_message(self, client, userdata, msg):
        record = {
            "ts": time.time(),
            "topic": msg.topic,
            "qos": msg.qos,
            "retain": msg.retain,
            "payload": msg.payload.decode(errors="replace"),
        }
        self._file.write(json.dumps(record) + "\n")
        self._file.flush()
        self.count += 1
        print(f"\r  Recorded {self.count} messages", end="", flush=True)

    def run(self):
        try:
            self.client.loop_forever()
        except KeyboardInterrupt:
            print(f"\nDone. {self.count} messages saved to {self.output_file}")
        finally:
            self._file.close()
            self.client.disconnect()


class Replayer:
    def __init__(self, host, port, input_file: str, speed: float = 1.0,
                 topic_prefix: str = "", username=None, password=None):
        self.input_file = input_file
        self.speed = speed
        self.topic_prefix = topic_prefix

        self.client = mqtt.Client()
        if username:
            self.client.username_pw_set(username, password)
        self.client.on_connect = lambda c, u, f, rc: print(f"Connected (rc={rc})")
        self.client.connect(host, port, 60)
        self.client.loop_start()

    def run(self):
        records = []
        with open(self.input_file) as f:
            for line in f:
                line = line.strip()
                if line:
                    records.append(json.loads(line))

        if not records:
            print("No records found.")
            return

        print(f"Replaying {len(records)} messages at {self.speed}x speed...")
        first_ts = records[0]["ts"]
        wall_start = time.time()

        for i, rec in enumerate(records):
            offset = (rec["ts"] - first_ts) / self.speed
            elapsed = time.time() - wall_start
            wait = offset - elapsed
            if wait > 0:
                time.sleep(wait)

            topic = self.topic_prefix + rec["topic"]
            payload = rec["payload"].encode()
            self.client.publish(topic, payload, qos=rec["qos"], retain=rec["retain"])
            print(f"\r  [{i+1}/{len(records)}] {topic}", end="", flush=True)

        print(f"\nDone. Replayed {len(records)} messages.")
        self.client.loop_stop()
        self.client.disconnect()


def main():
    parser = argparse.ArgumentParser(description="Record and replay MQTT messages")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--username", default=None)
    parser.add_argument("--password", default=None)

    sub = parser.add_subparsers(dest="command")

    p_rec = sub.add_parser("record", help="Record MQTT messages to a file")
    p_rec.add_argument("--topics", required=True, nargs="+", help="Topics to subscribe to")
    p_rec.add_argument("--output", required=True, help="Output .jsonl file")

    p_rep = sub.add_parser("replay", help="Replay recorded messages")
    p_rep.add_argument("--input", required=True, help="Input .jsonl file from record")
    p_rep.add_argument("--speed", type=float, default=1.0, help="Playback speed multiplier (default 1.0)")
    p_rep.add_argument("--topic-prefix", default="", help="Prefix to add to all replayed topics")

    args = parser.parse_args()
    if not args.command:
        parser.print_help()
        sys.exit(1)

    if args.command == "record":
        r = Recorder(args.host, args.port, args.topics, args.output, args.username, args.password)
        r.run()
    elif args.command == "replay":
        r = Replayer(args.host, args.port, args.input, args.speed, args.topic_prefix, args.username, args.password)
        r.run()


if __name__ == "__main__":
    main()
