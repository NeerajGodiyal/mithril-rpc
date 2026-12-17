package config

import (
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
)

func TestFeedConfigDefaultsDisabledAndBounded(t *testing.T) {
	v := viper.New()
	ApplyDefaults(v)

	assert.False(t, v.GetBool("feed.enabled"))
	assert.Equal(t, "127.0.0.1:10000", v.GetString("feed.grpc_listen"))
	assert.Equal(t, "", v.GetString("feed.token_file"))
	assert.Equal(t, "", v.GetString("feed.tls_cert_file"))
	assert.Equal(t, "", v.GetString("feed.tls_key_file"))
	assert.Empty(t, v.GetStringSlice("feed.modules"))
	assert.Equal(t, 16, v.GetInt("feed.max_subscribers"))
	assert.Equal(t, 0, v.GetInt("feed.max_connections"))
	assert.Equal(t, 10000, v.GetInt("feed.max_keys_per_subscriber"))
	assert.Equal(t, 100000, v.GetInt("feed.max_union_keys"))
	assert.False(t, v.GetBool("feed.allow_all_transactions"))
	assert.False(t, v.GetBool("feed.allow_all_accounts"))
	assert.Equal(t, 64, v.GetInt("feed.capture_queue_blocks"))
	assert.Equal(t, 64, v.GetInt("feed.subscriber_queue_mb"))
	assert.Equal(t, 512, v.GetInt("feed.resume_slots"))
	assert.Equal(t, 1024, v.GetInt("feed.resume_mb"))
	assert.Equal(t, "2m", v.GetString("feed.resume_grace"))
	assert.Equal(t, 128, v.GetInt("feed.max_bank_capture_mb"))
	assert.Equal(t, 4, v.GetInt("feed.max_recv_msg_mb"))
	assert.Equal(t, 64, v.GetInt("feed.max_send_msg_mb"))
	assert.True(t, v.GetBool("feed.full_tx_metadata"))
	assert.False(t, v.GetBool("feed.stream_intra_slot"))
	assert.True(t, v.GetBool("feed.history_resume"))
}
