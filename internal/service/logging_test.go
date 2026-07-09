package service

import "testing"

func TestDHTLogMessage(t *testing.T) {
	tests := []struct {
		name string
		args []any
		want string
	}{
		{
			name: "debug message parts",
			args: []any{"[DHT DEBUG] answering", "dht.Node", "qid", "abc"},
			want: "[DHT DEBUG] answering dht.Node qid abc",
		},
		{
			name: "colon suffix",
			args: []any{"bad dht node:", "invalid signature"},
			want: "bad dht node: invalid signature",
		},
		{
			name: "empty",
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := dhtLogMessage(tt.args...)
			if got != tt.want {
				t.Fatalf("dhtLogMessage() = %q, want %q", got, tt.want)
			}
		})
	}
}
