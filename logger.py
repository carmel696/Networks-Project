class Proc_Logger:
    def __init__(self):
        self.logging_dict = {}

    def create_peer_log(self, peer_id):
        """Create a log file for the given peer. OVERWRITES EXISTING DATA"""

        filename = f"proc_logging/peer_files/peer_{peer_id}/log_peer_{peer_id}.log"
        with open(filename, 'w') as f:
            f.write(f"")

        self.logging_dict[peer_id] = filename
        print("LOG:", self.logging_dict.values())


    def log_TCP_connection(self, time, sender_id, reciever_id, to_or_from):
        # self.create_peer_log(primary_peer_id)
        # self.create_peer_log(connected_peer_id)
        sending_peer_filename = self.logging_dict[sender_id]
        recieving_peer_filename = self.logging_dict[reciever_id]

        if to_or_from=="to":
            with open(sending_peer_filename, 'a') as f:
                f.write(f"{time}: Peer {sender_id} makes a connection to Peer {reciever_id}\n")
        elif to_or_from=="from":  # not just doing else because it would allow some unexpected behavior if the wrong string is put in
            with open(recieving_peer_filename, 'a') as f:
                f.write(f"{time}: Peer {reciever_id} makes a connection from Peer {sender_id}\n")


        
