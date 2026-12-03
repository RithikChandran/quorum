// Command quorum runs one node of a replicated key-value store.
//
//	quorum -id 1 -cluster 1=127.0.0.1:7001/127.0.0.1:8001,2=127.0.0.1:7002/127.0.0.1:8002,3=127.0.0.1:7003/127.0.0.1:8003
//
// Each cluster entry is id=raftAddr/httpAddr.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RithikChandran/quorum/raft"
	"github.com/RithikChandran/quorum/server"
)

func main() {
	id := flag.Uint64("id", 0, "this node's id")
	cluster := flag.String("cluster", "", "comma separated id=raftAddr/httpAddr")
	data := flag.String("data", "data", "directory for durable state")
	tick := flag.Duration("tick", 50*time.Millisecond, "raft tick interval")
	flag.Parse()

	raftAddr, httpAddr, err := parseCluster(*cluster)
	if err != nil || *id == 0 {
		fmt.Fprintln(os.Stderr, "usage: quorum -id N -cluster 1=host:port/host:port,...")
		os.Exit(2)
	}
	me := raft.NodeID(*id)
	if _, ok := raftAddr[me]; !ok {
		log.Fatalf("id %d not in cluster", me)
	}

	s, err := server.New(server.Config{ID: me, RaftAddr: raftAddr, HTTPAddr: httpAddr, DataDir: *data, Tick: *tick})
	if err != nil {
		log.Fatal(err)
	}
	go s.Run()
	log.Printf("node %d: raft on %s, http on %s", me, raftAddr[me], httpAddr[me])
	log.Fatal(http.ListenAndServe(httpAddr[me], s.Handler()))
}

func parseCluster(spec string) (map[raft.NodeID]string, map[raft.NodeID]string, error) {
	rafts, https := map[raft.NodeID]string{}, map[raft.NodeID]string{}
	for _, part := range strings.Split(spec, ",") {
		idStr, addrs, ok := strings.Cut(part, "=")
		if !ok {
			return nil, nil, fmt.Errorf("bad entry %q", part)
		}
		ra, ha, ok := strings.Cut(addrs, "/")
		if !ok {
			return nil, nil, fmt.Errorf("bad entry %q", part)
		}
		n, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || n == 0 {
			return nil, nil, fmt.Errorf("bad id %q", idStr)
		}
		rafts[raft.NodeID(n)], https[raft.NodeID(n)] = ra, ha
	}
	return rafts, https, nil
}
