import argparse
import logging
from pathlib import Path
import shutil
import sys
import time

from clients.client import Client
from main import load_config


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("peer_id", type=int)
    parser.add_argument(
        "--config-dir",
        type=Path,
        default=Path(__file__).resolve().parent / "project_config_file_small",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Use 127.0.0.1 and sequential ports for localhost testing",
    )
    parser.add_argument("--base-port", type=int, default=6001)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )
    config, peers = load_config(args.config_dir)
    peer_ids = [peer["peer_id"] for peer in peers]
    if len(peer_ids) != len(set(peer_ids)):
        parser.error("PeerInfo.cfg contains duplicate peer IDs")
    try:
        peer_index = peer_ids.index(args.peer_id)
    except ValueError:
        parser.error(f"PeerInfo.cfg does not contain peer {args.peer_id}")

    peer = peers[peer_index]
    host = "127.0.0.1" if args.local else peer["host"]
    port = args.base_port + peer_index if args.local else peer["port"]
    client = Client(args.peer_id, host, port, peer["has_file"], config)

    try:
        client.file_path.parent.mkdir(parents=True, exist_ok=True)
        if peer["has_file"]:
            source = args.config_dir / str(args.peer_id) / config["FileName"]
            shutil.copyfile(source, client.file_path)

        client.start()
        logging.info(
            "Peer %s is listening on %s:%s.",
            args.peer_id,
            host,
            client.port,
        )

        for earlier_index, earlier_peer in enumerate(peers[:peer_index]):
            earlier_host = (
                "127.0.0.1" if args.local else earlier_peer["host"]
            )
            earlier_port = (
                args.base_port + earlier_index
                if args.local
                else earlier_peer["port"]
            )
            while True:
                try:
                    client.connect(
                        earlier_host,
                        earlier_port,
                        earlier_peer["peer_id"],
                    )
                    break
                except OSError:
                    logging.info(
                        "Peer %s waiting to connect to earlier peer %s.",
                        args.peer_id,
                        earlier_peer["peer_id"],
                    )
                    time.sleep(0.5)

        while client.connection_error is None and not client.has_confirmed_completion(peer_ids):
            time.sleep(0.1)

        if client.connection_error is not None:
            raise client.connection_error

        logging.info(
            "Peer %s confirmed that all peers have the complete file.",
            args.peer_id,
        )
        return 0
    except KeyboardInterrupt:
        logging.info("Peer %s interrupted, stopping.", args.peer_id)
        return 130
    finally:
        client.stop()


if __name__ == "__main__":
    sys.exit(main())
