import json
import socket
import sys
import threading
import time
from typing import Dict, Tuple

# Protocol Constants
BUFFER_SIZE = 1024
UPDATE_INTERVAL = 0.05  # Time between routing table broadcasts (seconds)
CONVERGENCE_THRESHOLD = 50  # Number of unchanged updates before convergence
CONVERGENCE_DELAY = 0.1  # Delay before exiting after convergence


class RoutingTable:
    """
    Manages the routing table for distance vector routing.
    
    Each entry maps destination -> (distance, next_hop)
    """
    
    def __init__(self, local_port: int, neighbors: Dict[int, float]):
        """
        Initialize routing table with local node and direct neighbors.
        
        Args:
            local_port: Port number of this node
            neighbors: Dictionary mapping neighbor ports to link costs
        """
        self.table: Dict[int, Tuple[float, int]] = {}
        
        # Add self with distance 0
        self.table[local_port] = (0, local_port)
        
        # Add direct neighbors
        for neighbor_port, cost in neighbors.items():
            self.table[neighbor_port] = (cost, neighbor_port)
    
    def update(self, received_table: Dict[str, Tuple[float, int]], 
               sender_port: int, cost_to_sender: float) -> bool:
        """
        Update routing table based on received routing information.
        
        Implements Bellman-Ford equation: d(x,y) = min{c(x,v) + d(v,y)}
        
        Args:
            received_table: Routing table received from neighbor
            sender_port: Port of the neighbor that sent the table
            cost_to_sender: Cost to reach the sender
            
        Returns:
            True if any routes were updated, False otherwise
        """
        updated = False
        
        for dest_str, (distance, next_hop) in received_table.items():
            dest = int(dest_str)
            
            # Calculate new path distance through sender
            new_distance = cost_to_sender + distance
            
            # Update if this is a new destination or a shorter path
            if dest not in self.table or new_distance < self.table[dest][0]:
                self.table[dest] = (new_distance, sender_port)
                updated = True
        
        return updated
    
    def to_dict(self) -> Dict[int, Tuple[float, int]]:
        """Return routing table as a dictionary."""
        return self.table.copy()
    
    def __str__(self) -> str:
        """String representation of routing table for display."""
        lines = []
        for dest, (distance, next_hop) in sorted(self.table.items()):
            lines.append(f" - ({distance}) -> Node {dest}; Next hop -> Node {next_hop}")
        return '\n'.join(lines)


class DVNode:
    """
    Distance Vector Routing Node.
    
    Implements a node that participates in distance vector routing protocol,
    exchanging routing information with neighbors to build a complete network view.
    """
    
    def __init__(self, local_port: int, neighbors: Dict[int, float], is_last_node: bool = False):
        """
        Initialize distance vector routing node.
        
        Args:
            local_port: Port number for this node
            neighbors: Dictionary mapping neighbor ports to link costs
            is_last_node: If True, this node initiates routing table exchanges
        """
        self.local_port = local_port
        self.neighbors = neighbors
        self.is_last_node = is_last_node
        
        self.routing_table = RoutingTable(local_port, neighbors)
        self.no_update_counter = 0
        self.converged = False
        
        # Create and bind UDP socket
        try:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.socket.bind(('', local_port))
            print(f"Node {local_port} initialized on port {local_port}")
        except socket.error as e:
            print(f"Failed to create socket on port {local_port}: {e}")
            sys.exit(1)

    def listen_for_messages(self):
        """
        Background thread that continuously listens for routing table updates.
        """
        while not self.converged:
            try:
                data, addr = self.socket.recvfrom(BUFFER_SIZE)
                self._process_received_data(data, addr)
            except Exception as e:
                print(f"Error receiving data: {e}")

    def _process_received_data(self, data: bytes, addr: Tuple[str, int]):
        """
        Process incoming routing table update.
        
        Args:
            data: Raw JSON data containing routing table update
            addr: Address of sender (unused, port is in message)
        """
        try:
            message = json.loads(data.decode('utf-8'))
            
            sender_port = message["sender_port"]
            received_table = message["routing_table"]
            
            # Check if sender is the last node (initiates protocol)
            if message.get("is_last_node", False):
                self.is_last_node = True
            
            self._update_routing_table(received_table, sender_port)
            
        except (json.JSONDecodeError, KeyError) as e:
            print(f"Error processing received data: {e}")

    def _update_routing_table(self, received_table: Dict[str, Tuple[float, int]], 
                              sender_port: int):
        """
        Update routing table and propagate changes if needed.
        
        Args:
            received_table: Routing table from neighbor
            sender_port: Port number of neighbor that sent the update
        """
        if sender_port not in self.neighbors:
            print(f"Warning: Received update from unknown neighbor {sender_port}")
            return
        
        cost_to_sender = self.neighbors[sender_port]
        table_updated = self.routing_table.update(received_table, sender_port, cost_to_sender)
        
        if table_updated:
            self.no_update_counter = 0
            self.send_routing_table()
            self._display_routing_table()
        else:
            self.no_update_counter += 1
            
            # Check for convergence
            if self.no_update_counter >= CONVERGENCE_THRESHOLD:
                self._handle_convergence()

    def send_routing_table(self):
        """
        Broadcast routing table to all neighbors.
        """
        message = {
            "sender_port": self.local_port,
            "routing_table": self.routing_table.to_dict(),
            "is_last_node": self.is_last_node
        }
        
        encoded_message = json.dumps(message).encode('utf-8')
        
        for neighbor_port in self.neighbors:
            try:
                self.socket.sendto(encoded_message, ('localhost', neighbor_port))
            except socket.error as e:
                print(f"Error sending to neighbor {neighbor_port}: {e}")

    def _display_routing_table(self):
        """Display current routing table with timestamp."""
        timestamp = time.time()
        print(f"\n[{timestamp}] Node {self.local_port} Routing Table")
        print(self.routing_table)

    def _handle_convergence(self):
        """
        Handle protocol convergence - display final table and exit.
        """
        print(f"\n{'='*60}")
        print(f"Node {self.local_port} has converged!")
        print(f"{'='*60}")
        self._display_routing_table()
        self.converged = True
        time.sleep(CONVERGENCE_DELAY)

    def start(self):
        """
        Start the distance vector routing protocol.
        
        Waits until this node is marked as the last node, then begins
        broadcasting routing tables.
        """
        # Start listener thread
        listener_thread = threading.Thread(target=self.listen_for_messages, daemon=True)
        listener_thread.start()
        
        # Wait until we know we're the last node (initiator)
        while not self.is_last_node:
            time.sleep(0.1)
        
        print(f"Node {self.local_port} starting protocol as initiator")
        
        # Main protocol loop - broadcast routing tables
        try:
            while not self.converged:
                self.send_routing_table()
                time.sleep(UPDATE_INTERVAL)
        except KeyboardInterrupt:
            print(f"\nNode {self.local_port} shutting down...")

    def close(self):
        """Clean up resources."""
        self.socket.close()


def parse_arguments() -> Tuple[int, Dict[int, float], bool]:
    """
    Parse command line arguments.
    
    Expected format:
        python dvnode.py <local-port> <neighbor1-port> <cost-1> 
                         [<neighbor2-port> <cost-2> ...] [last]
    
    Returns:
        Tuple of (local_port, neighbors_dict, is_last_node)
        
    Raises:
        SystemExit: If arguments are invalid
    """
    if len(sys.argv) < 2:
        print("Usage: python dvnode.py <local-port> <neighbor1-port> <cost-1> "
              "[<neighbor2-port> <cost-2> ...] [last]")
        print("\nExample:")
        print("  python dvnode.py 5000 5001 1.0 5002 2.5")
        print("  python dvnode.py 5001 5000 1.0 last")
        sys.exit(1)

    # Check if last argument is 'last'
    is_last_node = sys.argv[-1] == 'last'
    args = sys.argv[:-1] if is_last_node else sys.argv[:]

    try:
        local_port = int(args[1])
        
        # Parse neighbor pairs (port, cost)
        if (len(args) - 2) % 2 != 0:
            raise ValueError("Each neighbor requires both port and cost")
        
        neighbors = {}
        for i in range(2, len(args), 2):
            neighbor_port = int(args[i])
            cost = float(args[i + 1])
            
            if cost < 0:
                raise ValueError(f"Cost cannot be negative: {cost}")
            
            neighbors[neighbor_port] = cost
        
        return local_port, neighbors, is_last_node
        
    except (ValueError, IndexError) as e:
        print(f"Error parsing arguments: {e}")
        sys.exit(1)


def main():
    """Main entry point for distance vector routing node."""
    local_port, neighbors, is_last_node = parse_arguments()
    
    print(f"\n{'='*60}")
    print(f"Distance Vector Routing Node")
    print(f"{'='*60}")
    print(f"Port: {local_port}")
    print(f"Neighbors: {neighbors}")
    print(f"Is initiator: {is_last_node}")
    print(f"{'='*60}\n")
    
    node = DVNode(local_port, neighbors, is_last_node)
    
    try:
        node.start()
    finally:
        node.close()


if __name__ == "__main__":
    main()