Network Protocols Implementation

Python implementations of Go-Back-N ARQ, DV routing, and a combined protocol.

gbnnode.py - Go-Back-N reliable transport
dvnode.py - Distance Vector routing  
cnnode.py - Combined routing and reliability with dynamic loss measurement

GBNNODE.PY

Reliable data transfer using sliding window and retransmissions.

Usage: python gbnnode.py <self-port> <peer-port> <window-size> <loss-method> <loss-value>

Example: python gbnnode.py 5000 5001 4 -p 0.1

Loss method is -p for probability between 0.0 and 1.0, or -d for deterministic where it drops every nth packet.

Start two nodes in separate terminals then type send followed by your message.

DVNODE.PY

Distributed shortest path routing using Bellman-Ford algorithm.

Usage: python dvnode.py <local-port> <neighbor1-port> <cost1> [<neighbor2-port> <cost2> ...] [last]

Example with 3 nodes:
Terminal 1: python dvnode.py 5000 5001 1.0 5002 2.0
Terminal 2: python dvnode.py 5001 5000 1.0 5002 3.0
Terminal 3: python dvnode.py 5002 5000 2.0 5001 3.0 last

The node marked last starts the protocol. Routing tables print automatically. Program exits when converged.

CNNODE.PY

Combines routing and reliable transfer. Measures actual link loss every 5 seconds and updates routes accordingly.

Usage: python cnnode.py <local-port> [receive <port> <loss> ...] [send <port> ...] [last] [-w <window>]

Example with 3 nodes:
Terminal 1: python cnnode.py 5000 receive 5001 0.1 send 5002 -w 5
Terminal 2: python cnnode.py 5001 receive 5000 0.05 5002 0.2 send -w 5
Terminal 3: python cnnode.py 5002 receive 5001 0.15 send 5000 -w 5 last

Commands at prompt:
send <port> <message> - Send message to destination port
table - Show routing table
stats - Show packet counts and measured loss rates
exit - Quit

Receive entries specify neighbors you can receive from and what loss rate to simulate. Send entries specify neighbors you can send to. Window size defaults to 5.

NOTES

All programs use localhost and UDP. Not for real internet use. Loss simulation tests protocol correctness. cnnode measures actual loss through probing which affects routing decisions. 
Programs print detailed logs showing packet flow and protocol state