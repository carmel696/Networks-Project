# Networks-Project

## Run with all peers in one process

Run `python3 main.py --local` to start the peers. The launcher exits once each peer confirms that every configured peer has the complete file. Press Ctrl+C to interrupt a run.

```sh
python3 main.py --local
```

## Run with peers as independent processes

Start one process per peer, in the order listed in `PeerInfo.cfg`. For example, open a terminal for each peer and run:

```sh
python3 peerProcess.py 1001
python3 peerProcess.py 1002
```

Each peer listens on its configured host and port, connects to earlier peers, and exits after confirming that every peer has the complete file. For localhost testing, add `--local` to each command; peers use `127.0.0.1` and sequential ports starting at 6001. Set a different first port with `--base-port`, or use another configuration directory with `--config-dir`.

Both launchers read `Common.cfg` and `PeerInfo.cfg` from the working directory by default, falling back to `project_config_file_small` when neither file is present. Place each seed file at `peer_<id>/<FileName>` in the working directory. When that file is absent, the launcher can copy it from `<config-dir>/<id>/<FileName>`, as used by the supplied sample. Downloads are written to `peer_<id>/<FileName>`.
