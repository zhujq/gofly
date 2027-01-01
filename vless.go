package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/zhujq/websocket"
)

const port = "9900"

var (
	no_auth     = []byte{0x05, 0x00}
	rsp_version = []byte{0x00, 0x00}
	//	with_auth = []byte{0x05, 0x02}
	//	auth_success = []byte{0x05, 0x00}
	//	auth_failed  = []byte{0x05, 0x01}
	gen_failed      = []byte{0x05, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
	connect_success = []byte{0x05, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
)

func BytesCombine(pBytes ...[]byte) []byte {
	var buffer bytes.Buffer
	for index := 0; index < len(pBytes); index++ {
		buffer.Write(pBytes[index])
	}
	return buffer.Bytes()
}

func handleUDP(clientConn net.Conn, target string) {
	// 1. 解析目标 UDP 地址
	udpAddr, err := net.ResolveUDPAddr("udp", target)
	if err != nil {
		log.Printf("resolve udp target %s failed: %v", target, err)
		return
	}

	// 2. 创建本地 UDP Socket 收发数据
	udpConn, err := net.ListenPacket("udp", ":0")
	if err != nil {
		log.Printf("listen udp failed: %v", err)
		return
	}
	defer udpConn.Close()

	// 3. 发送 VLESS 2 字节响应头: Version(0x00) + AddonsLen(0x00)
	if _, err := clientConn.Write([]byte{0x00, 0x00}); err != nil {
		return
	}

	var writeMu sync.Mutex
	errCh := make(chan error, 2)

	// 4. 客户端 -> 目标服务器（拆帧后发送 UDP）
	go func() {
		var lenBuf [2]byte
		for {
			// 读取 2 字节包长度
			if _, err := io.ReadFull(clientConn, lenBuf[:]); err != nil {
				errCh <- err
				return
			}
			pktLen := binary.BigEndian.Uint16(lenBuf[:])
			if pktLen == 0 {
				continue
			}

			// 读取完整 UDP 载荷
			payload := make([]byte, pktLen)
			if _, err := io.ReadFull(clientConn, payload); err != nil {
				errCh <- err
				return
			}

			if _, err := udpConn.WriteTo(payload, udpAddr); err != nil {
				errCh <- err
				return
			}
		}
	}()

	// 5. 目标服务器 -> 客户端（读取 UDP 后加 2 字节长度头封帧）
	go func() {
		buf := make([]byte, 65535)
		var lenBuf [2]byte
		for {
			// 设置读取超时，避免空闲 UDP 会话永久占用资源
			_ = udpConn.SetReadDeadline(time.Now().Add(60 * time.Second))
			n, _, err := udpConn.ReadFrom(buf)
			if err != nil {
				errCh <- err
				return
			}

			binary.BigEndian.PutUint16(lenBuf[:], uint16(n))

			writeMu.Lock()
			_, err1 := clientConn.Write(lenBuf[:])
			_, err2 := clientConn.Write(buf[:n])
			writeMu.Unlock()

			if err1 != nil || err2 != nil {
				errCh <- errors.New("write frame to client failed")
				return
			}
		}
	}()

	<-errCh
}

func defHandler(w http.ResponseWriter, r *http.Request) {
	ao := &websocket.AcceptOptions{InsecureSkipVerify: true}
	conn, err := websocket.Accept(w, r, ao)
	if err != nil {
		log.Println("webscoket accept err：", err)
		return
	}
	defer conn.Close(websocket.StatusInternalError, "inner error！")
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	b := [1024]byte{0x0}
	netconn := websocket.NetConn(ctx, conn, websocket.MessageBinary)
	n, err := netconn.Read(b[:])
	//	log.Println(n)
	if n < 24 {
		log.Println("Err length of less head")
		return
	}
	if err != nil {
		log.Println("Error reading from websocket conn,error is: ", err)
		return
	}

	if b[0] != 0x00 {
		netconn.Close()
		log.Println("Wrong vless version")
		return
	}
	uuid, err := uuid.FromBytes(b[1:17])
	if err != nil {
		log.Println("Error get uuid,error is: ", err)
		return
	}
	if uuid.String() != "b831381d-6324-4d53-ad4f-8cda48b30811" {
		log.Println("Error uuid")
		return
	}
	//	log.Println("uuid is:" + uuid.String())
	adlen := int(b[17])
	cmd := int(b[18+adlen])

	var port uint16
	binary.Read(bytes.NewReader(b[(19+adlen):(21+adlen)]), binary.BigEndian, &port)

	addtype := int(b[21+adlen])

	host := ""
	hostlen := 0
	nIndex := 0
	switch addtype {
	case 1:
		host = net.IPv4(b[22+adlen], b[23+adlen], b[24+adlen], b[25+adlen]).String()
		hostlen = 4
		nIndex = 25 + adlen
	case 2:
		hostlen = int(b[(22 + adlen)])
		host = string(b[(23 + adlen):(23 + adlen + hostlen)])
		nIndex = 23 + adlen + hostlen
	case 3:
		hostlen = 16
		host = net.IP{b[22+adlen], b[23+adlen], b[24+adlen], b[25+adlen], b[26+adlen], b[27+adlen], b[28+adlen], b[29+adlen], b[30+adlen], b[31+adlen], b[32+adlen], b[33+adlen], b[34+adlen], b[35+adlen], b[36+adlen], b[37+adlen]}.String()
		nIndex = 37 + adlen
	}
	//	log.Println(host + ":" + strconv.Itoa(int(port)))

	switch cmd {
	case 1:
		server, err := net.Dial("tcp", host+":"+strconv.Itoa(int(port)))
		if server != nil {
			defer server.Close()
		}
		if err != nil {
			log.Println("error to connect destination server,error is:", err)
			return
		}
		_, err = server.Write(b[nIndex:n])
		if err != nil {
			log.Println("error to write packet to destination server,error is:", err)
			return
		}
		netconn.Write(rsp_version)
		go io.Copy(server, netconn)
		io.Copy(netconn, server)

		return

	case 2:
		handleUDP(netconn, host+":"+strconv.Itoa(int(port)))

	default:
		log.Println("Only support TCP/UDP")
		return
	}
}

func main() {
	log.Println("Listening...")
	http.HandleFunc("/", defHandler)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
