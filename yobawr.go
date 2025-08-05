package main;


import (
	"fmt"
	"net"
	"time"

	"io/ioutil"
	"encoding/binary"

	"github.com/spf13/cobra"
	"github.com/jackc/pgx/v5/pgproto3"
)

var (
	hostName string
	port string
	restartLSN string
)

func waitRFQ(frontend *pgproto3.Frontend ) error {
	for {
		retmsg, err := frontend.Receive()
		if err != nil {
			fmt.Printf("failed to receive msg from db %v", err)
			return err
		}

		switch retmsg.(type) {
		case *pgproto3.ReadyForQuery:
			return nil
		default:
			fmt.Printf("received %+v\n", retmsg)
		}
	}
}

func ParseLSN(s string) (uint64, error) {
	var upperHalf uint64
	var lowerHalf uint64

	nparsed, err := fmt.Sscanf(s, "%X/%X", &upperHalf, &lowerHalf)
	if err != nil {
		return 0, fmt.Errorf("failed to parse LSN: %w", err)
	}
	if nparsed != 2 {
		return 0, fmt.Errorf("failed to parse LSN: unexpected format for %s", s)
	}

	return uint64((upperHalf << 32) + lowerHalf), nil
}

func getFlushedLsn() uint64 {
	b, err := ioutil.ReadFile("flushed_lsn")
	if err != nil {
		panic(err)
	}

	ss := string(b)

	lsn, err := ParseLSN(ss)

	if err != nil {
		panic(err)
	}

	return lsn
}


var streamCmd = &cobra.Command {
	Use:   "stream",
	Args: cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Printf("z-v %s:%s\n", hostName, port)

		endpoint := net.JoinHostPort(hostName, port)

		cc, err := net.Dial("tcp", endpoint)
		if err != nil {
			fmt.Printf("%v\n", err)
			return;
		}

		frontend := pgproto3.NewFrontend(cc, cc)
		frontend.Send(&pgproto3.StartupMessage{
			ProtocolVersion: 196608,
			Parameters: map[string]string{
				"user": "reshke",
				"database": "postgres",
				"options": "-c gp_session_role=utility",
				"replication": "true",
			},
		})
		if err := frontend.Flush(); err != nil {
			fmt.Printf("%v", err)
			return
		}

		if err := waitRFQ(frontend); err != nil {
			return
		}

		frontend.Send(&pgproto3.Query{
			String: "IDENTIFY_SYSTEM",
		})
		if err := frontend.Flush(); err != nil {
			fmt.Printf("%v", err)
			return
		}

		if err := waitRFQ(frontend); err != nil {
			return
		}

		frontend.Send(&pgproto3.Query{
			String: fmt.Sprintf(`START_REPLICATION SLOT "internal_wal_replication_slot" %s TIMELINE 1`, restartLSN),
		})
		if err := frontend.Flush(); err != nil {
			fmt.Printf("%v", err)
			return
		}
		for {
			retmsg, err := frontend.Receive()
			if err != nil {
				fmt.Printf("failed to receive msg from db %v", err)
				return
			}

			switch retmsg.(type) {
			case *pgproto3.ReadyForQuery:
				return
			default:
				fmt.Printf("received %+v\n", retmsg)
			}

			flushedLsn := getFlushedLsn()

			fmt.Printf("sending standby feedback with flushed lsn %d\n", flushedLsn)

			feedbackBt := []byte{}

			feedbackBt = append(feedbackBt, 'r')
			
			buf := make([]byte, 8)
			binary.BigEndian.PutUint64(buf, uint64(flushedLsn))
			
			/* write lsn */
			feedbackBt = append(feedbackBt, buf...)
			/* flush lsn */
			feedbackBt = append(feedbackBt, buf...)
			/* replay lsn */		
			feedbackBt = append(feedbackBt, buf...)
			
			/* send time */
			feedbackBt = append(feedbackBt, buf...)

			/*reply requested*/
			feedbackBt = append(feedbackBt, 0)

			frontend.Send(&pgproto3.CopyData{
				Data: feedbackBt,
			})
			if err := frontend.Flush(); err != nil {
				fmt.Printf("%v\n", err)
				return
			}

			time.Sleep(1 * time.Second)
		}

	},
}



func init() {
	streamCmd.PersistentFlags().StringVar(&hostName, "host", "", "")
	streamCmd.PersistentFlags().StringVar(&port, "port", "", "")
	streamCmd.PersistentFlags().StringVar(&restartLSN, "restart-lsn", "", "")
}

func main() {
	streamCmd.Execute()
}
