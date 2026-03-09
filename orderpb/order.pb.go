// Сгенерировано из proto/order.proto
// protoc --go_out=. proto/order.proto

package orderpb

/*
  Этот файл генерируется автоматически
  из .proto файла командой protoc.

  proto/order.proto:

  message Order {
    int32  amount  = 1; // копейки
    string product = 2;
  }

  Генерация:
  protoc --go_out=./orderpb \
    --go_opt=paths=source_relative \
    proto/order.proto
*/

type Order struct {
	Amount  int32  `json:"amount"`
	Product string `json:"product"`
}
