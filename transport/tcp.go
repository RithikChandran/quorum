// Package transport moves raft.Messages between real processes over TCP.
//
// Each peer gets one outbound connection with a bounded queue. If the queue
// is full or the connection is down, messages are dropped: Raft is built to
// survive message loss, and blocking the node loop on a slow peer would be
// far worse than retransmitting on the next heartbeat.
package transport

import (
	"bufio"
	"encoding/gob"
	"log"
	"net"
	"sync"
	"time"

	"github.com/RithikChandran/quorum/raft"
)

type TCP struct {
	id    raft.NodeID
	addrs map[raft.NodeID]string
	ln    net.Listener
	inbox chan raft.Message

	mu    sync.Mutex
	peers map[raft.NodeID]chan raft.Message
	done  chan struct{}
}

func Listen(id raft.NodeID, addrs map[raft.NodeID]string) (*TCP, error) {
	ln, err := net.Listen("tcp", addrs[id])
	if err != nil {
		return nil, err
	}
	t := &TCP{
		id: id, addrs: addrs, ln: ln,
		inbox: make(chan raft.Message, 4096),
		peers: map[raft.NodeID]chan raft.Message{},
		done:  make(chan struct{}),
	}
	for pid := range addrs {
		if pid != id {
			q := make(chan raft.Message, 1024)
			t.peers[pid] = q
			go t.sendLoop(pid, q)
		}
	}
	go t.acceptLoop()
	return t, nil
}

// Inbox delivers messages from all peers.
func (t *TCP) Inbox() <-chan raft.Message { return t.inbox }

// Send queues m for its destination without blocking.
func (t *TCP) Send(m raft.Message) {
	q, ok := t.peers[m.To]
	if !ok {
		return
	}
	select {
	case q <- m:
	default: // peer is slow or down: drop, Raft will retransmit
	}
}

func (t *TCP) Close() error {
	close(t.done)
	return t.ln.Close()
}

func (t *TCP) sendLoop(to raft.NodeID, q chan raft.Message) {
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-t.done:
			return
		default:
		}
		conn, err := net.DialTimeout("tcp", t.addrs[to], time.Second)
		if err != nil {
			time.Sleep(backoff)
			if backoff < time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 50 * time.Millisecond
		w := bufio.NewWriter(conn)
		enc := gob.NewEncoder(w)
		for err == nil {
			select {
			case <-t.done:
				conn.Close()
				return
			case m := <-q:
				if err = enc.Encode(&m); err != nil {
					break
				}
				// Batch whatever else is queued before flushing.
				for more := true; more && err == nil; {
					select {
					case m = <-q:
						err = enc.Encode(&m)
					default:
						more = false
					}
				}
				if err == nil {
					err = w.Flush()
				}
			}
		}
		conn.Close()
	}
}

func (t *TCP) acceptLoop() {
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.done:
				return
			default:
				log.Printf("transport: accept: %v", err)
				continue
			}
		}
		go func() {
			defer conn.Close()
			dec := gob.NewDecoder(bufio.NewReader(conn))
			for {
				var m raft.Message
				if err := dec.Decode(&m); err != nil {
					return
				}
				select {
				case t.inbox <- m:
				default: // node loop is behind: drop
				}
			}
		}()
	}
}
