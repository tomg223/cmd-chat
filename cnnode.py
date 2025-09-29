import json
import random
import socket
import struct
import sys
import threading
import time
from datetime import datetime
from typing import Dict, Tuple, Optional

# Protocol constants
TIMEOUT_SECONDS = 0.5
PROBE_INTERVAL = 5.0  # 5 seconds
UPDATE_INTERVAL = 0.1  # Send routing updates
CONVERGENCE_THRESHOLD = 30
BUFFER_SIZE = 2048

#packet types
TYPE_DATA = 0
TYPE_ACK = 1
TYPE_ROUTING = 2
TYPE_PROBE = 3
TYPE_PROBE_ACK = 4


class Packet:
    """
    Enhanced packet supporting multiple protocol types.
    
    Packet Structure:
    - 1 byte: packet type (DATA, ACK, ROUTING, PROBE, PROBE_ACK)
    - 4 bytes: sequence number (for DATA/ACK/PROBE packets)
    - Variable: payload (data or JSON routing table)
    """
    
    def __init__(self, packet_type: int, seq_num: int = 0, payload: str = ""):
        self.packet_type = packet_type
        self.seq_num = seq_num
        self.payload = payload
    
    def to_bytes(self) -> bytes:
        """Serialize packet to bytes."""
        type_byte = struct.pack('!B', self.packet_type)
        seq_bytes = struct.pack('!I', self.seq_num)
        payload_bytes = self.payload.encode('utf-8')
        return type_byte + seq_bytes + payload_bytes
    
    @staticmethod
    def from_bytes(data: bytes) -> 'Packet':
        """Deserialize packet from bytes."""
        packet_type = struct.unpack('!B', data[0:1])[0]
        seq_num = struct.unpack('!I', data[1:5])[0]
        payload = data[5:].decode('utf-8')
        return Packet(packet_type, seq_num, payload)


class NeighborInfo:
    """Tracks information about a neighbor."""
    
    def __init__(self, port: int, static_loss_rate: float = 0.0):
        self.port = port
        self.static_loss_rate = static_loss_rate  # Configured loss rate
        self.measured_loss_rate = 0.0  # Dynamically calculated
        self.probes_sent = 0
        self.probes_acked = 0
    
    def get_loss_rate(self) -> float:
        """Get current loss rate (measured if available, else static)."""
        if self.probes_sent > 0:
            loss_rate = 1.0 - (self.probes_acked / self.probes_sent)
            self.measured_loss_rate = loss_rate
            return loss_rate
        return self.static_loss_rate
    
    def record_probe_sent(self):
        """Record that a probe was sent."""
        self.probes_sent += 1
    
    def record_probe_ack(self):
        """Record that a probe ACK was received."""
        self.probes_acked += 1


class RoutingTable:
    """Manages routing table with loss-aware path computation."""
    
    def __init__(self, local_port: int):
        self.local_port = local_port
        self.table: Dict[int, Tuple[float, int]] = {local_port: (0.0, local_port)}
    
    def update(self, received_table: Dict, sender_port: int, cost_to_sender: float) -> bool:
        """Update routing table using Bellman-Ford with loss rates as costs."""
        updated = False
        
        for dest_str, (distance, next_hop) in received_table.items():
            dest = int(dest_str)
            new_distance = cost_to_sender + distance
            
            if dest not in self.table or new_distance < self.table[dest][0]:
                self.table[dest] = (new_distance, sender_port)
                updated = True
        
        return updated
    
    def get_next_hop(self, dest: int) -> Optional[int]:
        """Get next hop for destination."""
        if dest in self.table:
            return self.table[dest][1]
        return None
    
    def to_dict(self) -> Dict[int, Tuple[float, int]]:
        """Convert to dictionary for JSON serialization."""
        return self.table.copy()


class GBNState:
    """Manages Go-Back-N protocol state per neighbor."""
    
    def __init__(self, window_size: int):
        self.window_size = window_size
        self.base = 0
        self.next_seq_num = 0
        self.send_buffer: Dict[int, Packet] = {}
        self.timer: Optional[threading.Timer] = None
        self.timer_lock = threading.Lock()
        self.expected_seq_num = 0


class CNNode:
    """
    Combined Network Node implementing both routing and reliable transfer.
    """
    
    def __init__(self, local_port: int, neighbors: Dict[int, float], 
                 window_size: int = 5, is_last_node: bool = False):
        self.local_port = local_port
        self.window_size = window_size
        self.is_last_node = is_last_node
        
        # Neighbor management
        self.neighbors: Dict[int, NeighborInfo] = {
            port: NeighborInfo(port, loss_rate) 
            for port, loss_rate in neighbors.items()
        }
        
        # Routing table
        self.routing_table = RoutingTable(local_port)
        self._initialize_routing_table()
        
        # GBN state per neighbor
        self.gbn_states: Dict[int, GBNState] = {
            port: GBNState(window_size) for port in neighbors.keys()
        }
        
        # Convergence tracking
        self.no_update_counter = 0
        self.converged = False
        
        # Socket setup
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('', local_port))
        self.socket.settimeout(0.1)
        
        # Statistics
        self.packets_sent = 0
        self.packets_received = 0
        
        print(f"CNNode {local_port} initialized")
        print(f"Neighbors: {list(neighbors.keys())}")
    
    def _initialize_routing_table(self):
        """Initialize routing table with direct neighbors."""
        for port, neighbor in self.neighbors.items():
            cost = neighbor.get_loss_rate()
            self.routing_table.table[port] = (cost, port)
    
    # ========================================================================
    # ROUTING PROTOCOL
    # ========================================================================
    
    def send_routing_update(self):
        """Broadcast routing table to all neighbors."""
        message = {
            "sender_port": self.local_port,
            "routing_table": self.routing_table.to_dict(),
            "is_last_node": self.is_last_node
        }
        
        payload = json.dumps(message)
        packet = Packet(TYPE_ROUTING, 0, payload)
        
        for neighbor_port in self.neighbors.keys():
            try:
                self.socket.sendto(packet.to_bytes(), ('localhost', neighbor_port))
            except Exception as e:
                print(f"Error sending routing update to {neighbor_port}: {e}")
    
    def handle_routing_packet(self, packet: Packet, sender_port: int):
        """Process received routing update."""
        try:
            message = json.loads(packet.payload)
            sender = message["sender_port"]
            received_table = message["routing_table"]
            
            if message.get("is_last_node", False):
                self.is_last_node = True
            
            # Update routing table with current measured loss rate
            if sender in self.neighbors:
                cost = self.neighbors[sender].get_loss_rate()
                updated = self.routing_table.update(received_table, sender, cost)
                
                if updated:
                    self.no_update_counter = 0
                    self.display_routing_table()
                    self.send_routing_update()
                else:
                    self.no_update_counter += 1
                    
                    if self.no_update_counter >= CONVERGENCE_THRESHOLD:
                        if not self.converged:
                            self.converged = True
                            print(f"\n{'='*60}")
                            print(f"Node {self.local_port} CONVERGED")
                            print(f"{'='*60}")
                            self.display_routing_table()
                            
        except Exception as e:
            print(f"Error handling routing packet: {e}")
    
    def display_routing_table(self):
        """Display current routing table."""
        print(f"\n[{time.time():.3f}] Node {self.local_port} Routing Table:")
        for dest, (distance, next_hop) in sorted(self.routing_table.table.items()):
            print(f"  -> Node {dest}: distance={distance:.3f}, next_hop={next_hop}")
    
    # ========================================================================
    # PROBING & LOSS MEASUREMENT
    # ========================================================================
    
    def probe_neighbors(self):
        """Continuously probe neighbors to measure loss rates."""
        probe_seq = 0
        
        while True:
            time.sleep(PROBE_INTERVAL)
            
            for neighbor_port, neighbor_info in self.neighbors.items():
                # Send probe packet
                probe_packet = Packet(TYPE_PROBE, probe_seq, "")
                self.socket.sendto(probe_packet.to_bytes(), ('localhost', neighbor_port))
                neighbor_info.record_probe_sent()
                probe_seq += 1
                
                # Update routing table with new loss rates
                if probe_seq % 5 == 0:  # Update every 5 probes
                    new_cost = neighbor_info.get_loss_rate()
                    self.routing_table.table[neighbor_port] = (new_cost, neighbor_port)
    
    def handle_probe_packet(self, packet: Packet, sender_port: int):
        """Respond to probe with probe ACK."""
        if sender_port in self.neighbors:
            # Simulate loss based on neighbor's static loss rate
            if random.random() > self.neighbors[sender_port].static_loss_rate:
                ack_packet = Packet(TYPE_PROBE_ACK, packet.seq_num, "")
                self.socket.sendto(ack_packet.to_bytes(), ('localhost', sender_port))
    
    def handle_probe_ack(self, packet: Packet, sender_port: int):
        """Record probe ACK."""
        if sender_port in self.neighbors:
            self.neighbors[sender_port].record_probe_ack()
    
    # ========================================================================
    # GO-BACK-N PROTOCOL
    # ========================================================================
    
    def send_data(self, dest_port: int, message: str):
        """Send data to destination using GBN protocol."""
        if dest_port not in self.gbn_states:
            print(f"Error: No GBN state for destination {dest_port}")
            return
        
        gbn = self.gbn_states[dest_port]
        
        for char in message:
            # Wait if window is full
            while gbn.next_seq_num >= gbn.base + self.window_size:
                time.sleep(0.01)
            
            # Create and send packet
            packet = Packet(TYPE_DATA, gbn.next_seq_num, char)
            gbn.send_buffer[gbn.next_seq_num] = packet
            
            self.socket.sendto(packet.to_bytes(), ('localhost', dest_port))
            self.packets_sent += 1
            
            timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            print(f"[{timestamp}] packet{gbn.next_seq_num} '{char}' sent to {dest_port}")
            
            # Start timer if this is the base packet
            if gbn.base == gbn.next_seq_num:
                self.start_timer(gbn, dest_port)
            
            gbn.next_seq_num += 1
            time.sleep(0.05)
        
        # Wait for all ACKs
        while gbn.base < gbn.next_seq_num:
            time.sleep(0.1)
        
        print(f"\n[Summary] Message to {dest_port} delivered successfully")
    
    def handle_data_packet(self, packet: Packet, sender_port: int):
        """Handle incoming data packet and send ACK."""
        if sender_port not in self.gbn_states:
            return
        
        gbn = self.gbn_states[sender_port]
        
        # Simulate loss
        if random.random() <= self.neighbors[sender_port].static_loss_rate:
            timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            print(f"[{timestamp}] packet{packet.seq_num} '{packet.payload}' DROPPED (simulated)")
            return
        
        if packet.seq_num == gbn.expected_seq_num:
            # In-order packet
            timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            print(f"[{timestamp}] packet{packet.seq_num} '{packet.payload}' received from {sender_port}")
            
            # Send ACK
            ack_packet = Packet(TYPE_ACK, packet.seq_num, "")
            self.socket.sendto(ack_packet.to_bytes(), ('localhost', sender_port))
            print(f"[{timestamp}] ACK{packet.seq_num} sent to {sender_port}")
            
            gbn.expected_seq_num += 1
            self.packets_received += 1
        else:
            # Out of order - resend last ACK
            timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            if packet.seq_num > gbn.expected_seq_num:
                print(f"[{timestamp}] Out-of-order packet{packet.seq_num} discarded")
            
            if gbn.expected_seq_num > 0:
                ack_packet = Packet(TYPE_ACK, gbn.expected_seq_num - 1, "")
                self.socket.sendto(ack_packet.to_bytes(), ('localhost', sender_port))
    
    def handle_ack_packet(self, packet: Packet, sender_port: int):
        """Handle ACK packet."""
        if sender_port not in self.gbn_states:
            return
        
        gbn = self.gbn_states[sender_port]
        
        # Simulate ACK loss
        if random.random() <= self.neighbors[sender_port].static_loss_rate:
            timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            print(f"[{timestamp}] ACK{packet.seq_num} DROPPED (simulated)")
            return
        
        timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        print(f"[{timestamp}] ACK{packet.seq_num} received, window moves to {packet.seq_num + 1}")
        
        # Remove acknowledged packets
        gbn.send_buffer = {k: v for k, v in gbn.send_buffer.items() if k > packet.seq_num}
        
        if packet.seq_num >= gbn.base:
            gbn.base = packet.seq_num + 1
            
            with gbn.timer_lock:
                if gbn.timer:
                    gbn.timer.cancel()
                
                if gbn.base == gbn.next_seq_num:
                    gbn.timer = None
                else:
                    self.start_timer(gbn, sender_port)
    
    def start_timer(self, gbn: GBNState, dest_port: int):
        """Start retransmission timer."""
        with gbn.timer_lock:
            if gbn.timer:
                gbn.timer.cancel()
            gbn.timer = threading.Timer(TIMEOUT_SECONDS, lambda: self.handle_timeout(gbn, dest_port))
            gbn.timer.start()
    
    def handle_timeout(self, gbn: GBNState, dest_port: int):
        """Handle timeout by retransmitting window."""
        timestamp = time.time()
        print(f"[{timestamp}] TIMEOUT - Retransmitting window to {dest_port}")
        
        for seq in range(gbn.base, min(gbn.base + self.window_size, gbn.next_seq_num)):
            packet = gbn.send_buffer.get(seq)
            if packet:
                self.socket.sendto(packet.to_bytes(), ('localhost', dest_port))
                print(f"[{timestamp}] packet{seq} retransmitted to {dest_port}")
        
        self.start_timer(gbn, dest_port)
    
    # ========================================================================
    # MAIN PACKET HANDLER
    # ========================================================================
    
    def listen_for_packets(self):
        """Main listener thread for all packet types."""
        while True:
            try:
                data, addr = self.socket.recvfrom(BUFFER_SIZE)
                sender_port = addr[1]
                
                packet = Packet.from_bytes(data)
                
                # Route to appropriate handler
                if packet.packet_type == TYPE_ROUTING:
                    self.handle_routing_packet(packet, sender_port)
                elif packet.packet_type == TYPE_DATA:
                    self.handle_data_packet(packet, sender_port)
                elif packet.packet_type == TYPE_ACK:
                    self.handle_ack_packet(packet, sender_port)
                elif packet.packet_type == TYPE_PROBE:
                    self.handle_probe_packet(packet, sender_port)
                elif packet.packet_type == TYPE_PROBE_ACK:
                    self.handle_probe_ack(packet, sender_port)
                    
            except socket.timeout:
                continue
            except Exception as e:
                pass  # Ignore errors, keep listening
    
    def routing_update_loop(self):
        """Continuously send routing updates."""
        while not self.is_last_node:
            time.sleep(0.1)
        
        print(f"Node {self.local_port} is initiator - starting routing protocol")
        
        while not self.converged:
            self.send_routing_update()
            time.sleep(UPDATE_INTERVAL)
    
    def start(self):
        """Start all protocol threads."""
        # Start listener
        listener_thread = threading.Thread(target=self.listen_for_packets, daemon=True)
        listener_thread.start()
        
        # Start routing updates
        routing_thread = threading.Thread(target=self.routing_update_loop, daemon=True)
        routing_thread.start()
        
        # Start probing
        probe_thread = threading.Thread(target=self.probe_neighbors, daemon=True)
        probe_thread.start()
        
        # Command loop
        print(f"\nNode {self.local_port} ready. Commands:")
        print("  send <dest-port> <message>")
        print("  table")
        print("  stats")
        print("  exit")
        
        while True:
            try:
                user_input = input(f"\nnode{self.local_port}> ")
                
                if user_input.startswith("send "):
                    parts = user_input.split(maxsplit=2)
                    if len(parts) >= 3:
                        dest_port = int(parts[1])
                        message = parts[2]
                        self.send_data(dest_port, message)
                    else:
                        print("Usage: send <dest-port> <message>")
                
                elif user_input == "table":
                    self.display_routing_table()
                
                elif user_input == "stats":
                    print(f"\nStatistics for Node {self.local_port}:")
                    print(f"  Packets sent: {self.packets_sent}")
                    print(f"  Packets received: {self.packets_received}")
                    print(f"\nNeighbor Loss Rates:")
                    for port, neighbor in self.neighbors.items():
                        print(f"  {port}: {neighbor.get_loss_rate():.2%} "
                              f"({neighbor.probes_acked}/{neighbor.probes_sent} probes)")
                
                elif user_input == "exit":
                    break
                    
            except KeyboardInterrupt:
                print("\nExiting...")
                break
            except Exception as e:
                print(f"Error: {e}")
        
        self.socket.close()


def parse_arguments():
    """
    Parse command line arguments.
    
    Format: python cnnode.py <local-port> receive <port1> <loss1> ... send <port2> ... [last]
    """
    if len(sys.argv) < 2:
        print("Usage: python cnnode.py <local-port> receive <neighbor1-port> <loss-rate-1> "
              "... send <neighbor2-port> ... [last] [-w <window-size>]")
        print("\nExample:")
        print("  python cnnode.py 5000 receive 5001 0.1 send 5002 -w 5")
        print("  python cnnode.py 5001 receive 5000 0.1 5002 0.2 last")
        sys.exit(1)
    
    local_port = int(sys.argv[1])
    neighbors = {}
    mode = None
    is_last_node = False
    window_size = 5
    
    i = 2
    while i < len(sys.argv):
        arg = sys.argv[i]
        
        if arg == 'receive':
            mode = 'receive'
        elif arg == 'send':
            mode = 'send'
        elif arg == 'last':
            is_last_node = True
        elif arg == '-w':
            window_size = int(sys.argv[i + 1])
            i += 1
        else:
            try:
                port = int(arg)
                if mode == 'receive':
                    loss_rate = float(sys.argv[i + 1])
                    neighbors[port] = loss_rate
                    i += 1
                elif mode == 'send':
                    neighbors[port] = 0.0  # No configured loss for send-only
            except (ValueError, IndexError):
                print(f"Error parsing argument: {arg}")
                sys.exit(1)
        
        i += 1
    
    return local_port, neighbors, window_size, is_last_node


def main():
    """Main entry point."""
    local_port, neighbors, window_size, is_last_node = parse_arguments()
    
    print(f"\n{'='*70}")
    print(f"Combined Network Node (CN Node)")
    print(f"{'='*70}")
    print(f"Port: {local_port}")
    print(f"Window Size: {window_size}")
    print(f"Neighbors: {neighbors}")
    print(f"Initiator: {is_last_node}")
    print(f"{'='*70}\n")
    
    node = CNNode(local_port, neighbors, window_size, is_last_node)
    node.start()


if __name__ == "__main__":
    main()