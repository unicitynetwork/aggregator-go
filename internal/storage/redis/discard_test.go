package redis

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/unicitynetwork/aggregator-go/internal/models"
)

type failSecondAck struct {
	ids []string
}

func (h *failSecondAck) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *failSecondAck) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *failSecondAck) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "xack" {
			return errors.New("unexpected command")
		}
		h.ids = append(h.ids, cmd.Args()[3].(string))
		if len(h.ids) == 2 {
			return errors.New("second XACK failed")
		}
		cmd.(*redis.IntCmd).SetVal(1)
		return nil
	}
}

func TestDiscardReportsConfirmedBatches(t *testing.T) {
	client := redis.NewClient(&redis.Options{})
	defer client.Close()
	hook := &failSecondAck{}
	client.AddHook(hook)
	cfg := DefaultBatchConfig()
	cfg.AckBatchSize = 1
	cs := NewCommitmentStorage(client, "test", "test", cfg, nil)
	defer cs.Close(t.Context())

	requests := []*models.CertificationRequest{{StreamID: "1-0"}, {StreamID: "2-0"}, {StreamID: "3-0"}}
	retired, err := cs.Discard(t.Context(), requests)
	require.ErrorContains(t, err, "second XACK failed")
	require.Equal(t, requests[:1], retired)
	require.Len(t, cs.deleteQueue, 1)
	require.Equal(t, []string{"1-0"}, <-cs.deleteQueue)

	retried, err := cs.Discard(t.Context(), requests[len(retired):])
	require.NoError(t, err)
	require.Equal(t, requests[1:], retried)
	require.Equal(t, []string{"1-0", "2-0", "2-0", "3-0"}, hook.ids)
}
