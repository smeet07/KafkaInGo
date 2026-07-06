package main
import (
	"fmt"
	"time"
	"github.com/Smeet07/KafkaInGo/internal/producer"
)

type Server struct{
	producer *producer.KafkaProducer
}

func NewServer()*Server{
	return &Server{
		producer:producer.NewKafkaProducer("",)
	}

}
func (s *Server) produceMessage() {
	ticker := time.NewTicker(1 * time.Second)
	id:=0
	defer ticker.Stop()
	for t:=range ticker.C{
		msg:=fmt.Sprintf("hello from kafka, msgID = %d, ts=%s",id,t.Format("15:20:20"))
		s.producer.Produce(msg)
		id++
	}
}
func main()
{
	s:=NewServer()
	s.produceMessage()
}