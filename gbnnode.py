import random
import socket
import struct
import sys
import threading
import time
from datetime import datetime
from typing import Dict, Optional, Tuple

# Protocol Constants
SEQUENCE_NUMBER_SIZE = 4
ACK_FLAG_SIZE = 1
TIMEOUT_SECONDS = 0.5
DEFAULT_BUFFER_SIZE = 1024

# Network Constants
LOCALHOST = '127.0.0.1'


class Packet:
    """
    Represents a network packet with sequence number, data, and ACK flag.
    
    Attributes:
        seq_num: Unique sequence number for ordering packets
        data: String payload of the packet
        ack: Boolean flag indicating if this is an acknowledgment packet
    """
    
    def __init__(self, seq_num: int, data: str, ack: bool = False):
        if not isinstance(seq_num, int) or seq_num < 0:
            raise ValueError(f"Sequence number must be a non-negative integer, got {seq_num}")
        
        self.seq_num = seq_num
        self.data = data
        self.ack = ack

    def to_bytes(self) -> bytes:
        """
        Serialize packet to bytes for network transmission.
        
        Format: [4 bytes seq_num][1 byte ack_flag][variable length data]
        
        Returns:
            Byte representation of the packet
        """
        ack_byte = b'\x01' if self.ack else b'\x00'
        packed_seq_num = struct.pack('!I', self.seq_num)
        return packed_seq_num + ack_byte + self.data.encode('utf-8')

    @staticmethod
    def from_bytes(bytes_data: bytes) -> 'Packet':
        """
        Deserialize packet from bytes received over network.
        
        Args:
            bytes_data: Raw bytes from network socket
            
        Returns:
            Reconstructed Packet object
        """
        seq_num = struct.unpack('!I', bytes_data[:4])[0]
        ack = bytes_data[4] == 1
        data = bytes_data[5:].decode('utf-8')
        return Packet(seq_num, data, ack)


class PacketLossSimulator:
    """Simulates packet loss for network testing."""
    
    @staticmethod
    def should_drop_packet(method: str, value: float, seq_num: int) -> bool:
        """
        Determines if a packet should be dropped based on simulation method.
        
        Args:
            method: Either '-p' (probabilistic) or '-d' (deterministic)
            value: Loss probability (for -p) or interval (for -d)
            seq_num: Current sequence number (used for deterministic method)
            
        Returns:
            True if packet should be dropped, False otherwise
        """
        if method == '-p':
            return random.random() <= value
        elif method == '-d':
            return (seq_num + 1) % int(value) == 0
        return False


class GBNProtocol:
    """
    Implements the Go-Back-N protocol for reliable data transfer.
    
    Manages sliding window, packet buffering, timeouts, and retransmissions.
    """
    
    def __init__(self, sock: socket.socket, peer_addr: Tuple[str, int], 
                 window_size: int, drop_method: str, drop_value: float):
        self.sock = sock
        self.peer_addr = peer_addr
        self.window_size = window_size
        self.drop_method = drop_method
        self.drop_value = drop_value
        
        # Sliding window state
        self.base = 0
        self.next_seq_num = 0
        self.send_buffer: Dict[int, Packet] = {}
        
        # Statistics
        self.total_packets_sent = 0
        self.total_acks_received = 0
        
        # Timer management
        self.timer: Optional[threading.Timer] = None
        self.timer_lock = threading.Lock()
        
        self.sock.settimeout(TIMEOUT_SECONDS)
        self.loss_simulator = PacketLossSimulator()

    def start_timer(self):
        """Start or restart the retransmission timer."""
        with self.timer_lock:
            if self.timer:
                self.timer.cancel()
            self.timer = threading.Timer(TIMEOUT_SECONDS, self._handle_timeout)
            self.timer.start()

    def stop_timer(self):
        """Stop the retransmission timer."""
        with self.timer_lock:
            if self.timer:
                self.timer.cancel()
                self.timer = None

    def _handle_timeout(self):
        """Handle timeout by retransmitting all unacknowledged packets in window."""
        timestamp = time.time()
        print(f"[{timestamp}] Timeout occurred, retransmitting window from packet {self.base}")
        
        for seq in range(self.base, min(self.base + self.window_size, self.next_seq_num)):
            packet = self.send_buffer.get(seq)
            if packet:
                self.total_packets_sent += 1
                self.sock.sendto(packet.to_bytes(), self.peer_addr)
                print(f"[{timestamp}] packet{packet.seq_num} retransmitted")
        
        self.start_timer()

    def _ack_receiver_thread(self):
        """
        Background thread that listens for ACKs and incoming packets.
        Handles cumulative acknowledgments and updates sliding window.
        """
        expected_seq_num = 0
        
        while True:
            try:
                rcv_packet, _ = self.sock.recvfrom(DEFAULT_BUFFER_SIZE)
                packet = Packet.from_bytes(rcv_packet)
                current_time = datetime.now().strftime("%H:%M:%S.%f")[:-3]
                
                if packet.ack:
                    self._handle_ack(packet, current_time)
                else:
                    expected_seq_num = self._handle_data_packet(packet, expected_seq_num, current_time)
                    
            except socket.timeout:
                continue
            except Exception as e:
                print(f"Error in ACK receiver: {e}")

    def _handle_ack(self, packet: Packet, timestamp: str):
        """Process received acknowledgment packet."""
        if self.loss_simulator.should_drop_packet(self.drop_method, self.drop_value, packet.seq_num):
            print(f"[{timestamp}] ACK{packet.seq_num} discarded (simulated loss)")
            return
        
        print(f"[{timestamp}] ACK{packet.seq_num} received, window moves to {packet.seq_num + 1}")
        
        # Remove acknowledged packets from buffer
        self.send_buffer = {k: v for k, v in self.send_buffer.items() if k > packet.seq_num}
        
        # Update sliding window base
        if packet.seq_num >= self.base:
            self.base = packet.seq_num + 1
            if self.base == self.next_seq_num:
                self.stop_timer()
            else:
                self.start_timer()
        
        self.total_acks_received += 1

    def _handle_data_packet(self, packet: Packet, expected_seq_num: int, timestamp: str) -> int:
        """Process received data packet and send acknowledgment."""
        if self.loss_simulator.should_drop_packet(self.drop_method, self.drop_value, packet.seq_num):
            print(f"[{timestamp}] packet{packet.seq_num} {packet.data} discarded (simulated loss)")
            return expected_seq_num
        
        if packet.seq_num == expected_seq_num:
            print(f"[{timestamp}] packet{packet.seq_num} {packet.data} received")
            ack = Packet(packet.seq_num, "", ack=True)
            self.sock.sendto(ack.to_bytes(), self.peer_addr)
            print(f"[{timestamp}] ACK{packet.seq_num} sent, expecting packet{packet.seq_num + 1}")
            return expected_seq_num + 1
        elif packet.seq_num > expected_seq_num:
            print(f"[{timestamp}] Out of order packet{packet.seq_num} {packet.data} discarded")
        else:
            # Duplicate packet - resend ACK
            print(f"[{timestamp}] Duplicate packet{packet.seq_num} received")
            if expected_seq_num > 0:
                ack = Packet(expected_seq_num - 1, "", ack=True)
                self.sock.sendto(ack.to_bytes(), self.peer_addr)
                print(f"[{timestamp}] ACK{expected_seq_num - 1} resent")
        
        return expected_seq_num

    def send_message(self, message: str):
        """
        Send a message character by character using the GBN protocol.
        
        Args:
            message: String message to transmit
        """
        packets_sent = 0
        
        for char in message:
            packet = Packet(self.next_seq_num, char, ack=False)
            
            # Wait if window is full
            while self.next_seq_num >= self.base + self.window_size:
                time.sleep(0.01)
            
            # Send packet
            self.send_buffer[self.next_seq_num] = packet
            self.total_packets_sent += 1
            self.sock.sendto(packet.to_bytes(), self.peer_addr)
            
            timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
            print(f"[{timestamp}] packet{packet.seq_num} {char} sent")
            
            if self.base == self.next_seq_num:
                self.start_timer()
            
            self.next_seq_num += 1
            packets_sent += 1
            time.sleep(0.1)  # Simulate transmission delay
        
        # Wait for all packets to be acknowledged
        while self.base < packets_sent:
            time.sleep(0.1)
        
        self._print_statistics()

    def _print_statistics(self):
        """Print transmission statistics."""
        packets_lost = self.total_packets_sent - self.total_acks_received
        loss_rate = (packets_lost / self.total_packets_sent * 100) if self.total_packets_sent > 0 else 0
        print(f"\n[Summary] {packets_lost}/{self.total_packets_sent} packets lost, "
              f"loss rate = {loss_rate:.2f}%")

    def start(self):
        """Start the protocol and begin accepting messages."""
        # Start ACK receiver thread
        ack_thread = threading.Thread(target=self._ack_receiver_thread, daemon=True)
        ack_thread.start()
        
        # Main message loop
        while True:
            try:
                user_input = input("node> ")
                
                if user_input.startswith("send "):
                    message = user_input[5:]
                    self.send_message(message)
                elif user_input == "exit":
                    break
                    
            except KeyboardInterrupt:
                print("\nExiting...")
                break


def create_udp_socket(port: int) -> socket.socket:
    """
    Create and bind a UDP socket to the specified port.
    
    Args:
        port: Port number to bind to
        
    Returns:
        Configured UDP socket
        
    Raises:
        socket.error: If socket creation or binding fails
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((LOCALHOST, port))
    return sock


def parse_arguments() -> Tuple[int, int, int, str, float]:
    """
    Parse command line arguments.
    
    Returns:
        Tuple of (self_port, peer_port, window_size, drop_method, drop_value)
        
    Raises:
        SystemExit: If arguments are invalid
    """
    if len(sys.argv) < 6:
        print("Usage: python gbnnode.py <self-port> <peer-port> <window-size> "
              "[-d <value> | -p <probability>]")
        print("\nOptions:")
        print("  -d <value>: Deterministic loss (drop every nth packet)")
        print("  -p <probability>: Probabilistic loss (drop with given probability)")
        sys.exit(1)

    try:
        self_port = int(sys.argv[1])
        peer_port = int(sys.argv[2])
        window_size = int(sys.argv[3])
        drop_method = sys.argv[4]
        drop_value = float(sys.argv[5])
        
        if drop_method not in ['-d', '-p']:
            raise ValueError("Drop method must be '-d' or '-p'")
        
        if drop_method == '-p' and not (0 <= drop_value <= 1):
            raise ValueError("Probability must be between 0 and 1")
            
        return self_port, peer_port, window_size, drop_method, drop_value
        
    except (ValueError, IndexError) as e:
        print(f"Error parsing arguments: {e}")
        sys.exit(1)


def main():
    """Main entry point for the GBN protocol node."""
    self_port, peer_port, window_size, drop_method, drop_value = parse_arguments()
    
    print(f"Starting GBN node on port {self_port}")
    print(f"Peer: {peer_port}, Window: {window_size}, "
          f"Loss: {drop_method} {drop_value}")
    
    try:
        sock = create_udp_socket(self_port)
        peer_addr = (LOCALHOST, peer_port)
        
        protocol = GBNProtocol(sock, peer_addr, window_size, drop_method, drop_value)
        protocol.start()
        
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        sock.close()


if __name__ == "__main__":
    main()