package storage

import (
	"errors"
	"testing"

	aliyunCred "github.com/aliyun/credentials-go/credentials"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

type fakeAliCred struct {
	model    *aliyunCred.CredentialModel
	err      error
	credType string
}

func (f *fakeAliCred) GetCredential() (*aliyunCred.CredentialModel, error) {
	return f.model, f.err
}

func (f *fakeAliCred) GetAccessKeyId() (*string, error)     { return nil, nil }
func (f *fakeAliCred) GetAccessKeySecret() (*string, error) { return nil, nil }
func (f *fakeAliCred) GetSecurityToken() (*string, error)   { return nil, nil }
func (f *fakeAliCred) GetBearerToken() *string              { return nil }
func (f *fakeAliCred) GetType() *string                     { return new(f.credType) }

func TestAliCredProviderLogsProviderChanges(t *testing.T) {
	logs := observeStorageLogs(t)
	fake := &fakeAliCred{credType: "default", model: &aliyunCred.CredentialModel{
		AccessKeyId:     new("private-access-key"),
		AccessKeySecret: new("private-secret-key"),
		SecurityToken:   new("private-session-token"),
		ProviderName:    new("default/oidc_role_arn"),
	}}
	p := &aliCredProvider{cred: fake}

	for _, name := range []string{"default/oidc_role_arn", "default/ecs_ram_role", ""} {
		previous := p.providerName
		fake.model.ProviderName = new(name)
		_, err := p.Retrieve(t.Context())
		require.NoError(t, err)

		entries := logs.TakeAll()
		require.Len(t, entries, 1)
		assert.Equal(t, zapcore.InfoLevel, entries[0].Level)
		assert.Equal(t, "aliyun credential provider resolved", entries[0].Message)
		wantName := name
		if wantName == "" {
			wantName = "unknown"
		}
		assert.Equal(t, map[string]any{
			"credential_type":        "default",
			"provider_name":          wantName,
			"previous_provider_name": previous,
			"recovered":              false,
		}, entries[0].ContextMap())

		// A rotated session from the same provider must not emit another log.
		fake.model.AccessKeyId = new("rotated-private-access-key")
		_, err = p.Retrieve(t.Context())
		require.NoError(t, err)
		assert.Zero(t, logs.Len())
	}
}

func TestAliCredProviderLogsFailureAndRecovery(t *testing.T) {
	for _, resolved := range []bool{false, true} {
		name := "InitialFailure"
		if resolved {
			name = "FailureAfterResolution"
		}
		t.Run(name, func(t *testing.T) {
			logs := observeStorageLogs(t)
			fake := &fakeAliCred{credType: "oidc_role_arn", model: &aliyunCred.CredentialModel{
				ProviderName: new("oidc_role_arn"),
			}}
			p := &aliCredProvider{cred: fake}
			previous := ""
			if resolved {
				_, err := p.Retrieve(t.Context())
				require.NoError(t, err)
				logs.TakeAll()
				previous = "oidc_role_arn"
			}

			fake.err = errors.New("sts request timeout")
			for range 2 {
				_, err := p.Retrieve(t.Context())
				assert.ErrorIs(t, err, fake.err)
			}
			entries := logs.TakeAll()
			require.Len(t, entries, 1)
			assert.Equal(t, zapcore.WarnLevel, entries[0].Level)
			assert.Equal(t, "aliyun credential retrieval failed", entries[0].Message)
			assert.Equal(t, map[string]any{
				"credential_type":    "oidc_role_arn",
				"last_provider_name": previous,
				"error":              fake.err.Error(),
			}, entries[0].ContextMap())

			fake.err = nil
			_, err := p.Retrieve(t.Context())
			require.NoError(t, err)
			entries = logs.TakeAll()
			require.Len(t, entries, 1)
			assert.Equal(t, zapcore.InfoLevel, entries[0].Level)
			assert.Equal(t, "aliyun credential provider resolved", entries[0].Message)
			assert.Equal(t, map[string]any{
				"credential_type":        "oidc_role_arn",
				"provider_name":          "oidc_role_arn",
				"previous_provider_name": previous,
				"recovered":              true,
			}, entries[0].ContextMap())
		})
	}
}
func TestNewAliyunCredential(t *testing.T) {
	allEnvKeys := []string{
		"ALIBABA_CLOUD_ACCESS_KEY_ID",
		"ALIBABA_CLOUD_ACCESS_KEY_SECRET",
		"ALIBABA_CLOUD_OIDC_TOKEN_FILE",
		"ALIBABA_CLOUD_OIDC_PROVIDER_ARN",
		"ALIBABA_CLOUD_ROLE_ARN",
	}

	tests := []struct {
		name     string
		env      map[string]string
		wantType string
		wantAK   string
		wantSK   string
		wantErr  bool
	}{
		{
			name:     "NoEnvVarsUsesDefault",
			wantType: "default",
		},
		{
			name: "FullRRSAEnvUsesExplicitOIDC",
			env: map[string]string{
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE":   "/var/run/secrets/tokens/oidc-token",
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
				"ALIBABA_CLOUD_ROLE_ARN":          "acs:ram::1234567890123456:role/example-role",
			},
			wantType: "oidc_role_arn",
		},
		{
			name: "StaticEnvTakesPrecedenceOverRRSA",
			env: map[string]string{
				"ALIBABA_CLOUD_ACCESS_KEY_ID":     "static-ak",
				"ALIBABA_CLOUD_ACCESS_KEY_SECRET": "static-sk",
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE":   "/var/run/secrets/tokens/oidc-token",
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
				"ALIBABA_CLOUD_ROLE_ARN":          "acs:ram::1234567890123456:role/example-role",
			},
			wantType: "default",
			wantAK:   "static-ak",
			wantSK:   "static-sk",
		},
		{
			name: "PartialStaticEnvWithRRSAUsesExplicitOIDC",
			env: map[string]string{
				"ALIBABA_CLOUD_ACCESS_KEY_ID":     "static-ak-only",
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE":   "/var/run/secrets/tokens/oidc-token",
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
				"ALIBABA_CLOUD_ROLE_ARN":          "acs:ram::1234567890123456:role/example-role",
			},
			wantType: "oidc_role_arn",
		},
		{
			name: "PartialRRSAOnlyTokenFileFailsFast",
			env: map[string]string{
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE": "/var/run/secrets/tokens/oidc-token",
			},
			wantErr: true,
		},
		{
			name: "PartialRRSAMissingRoleARNFailsFast",
			env: map[string]string{
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE":   "/var/run/secrets/tokens/oidc-token",
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
			},
			wantErr: true,
		},
		{
			name: "PartialRRSAOnlyProviderARNFailsFast",
			env: map[string]string{
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
			},
			wantErr: true,
		},
		{
			name: "RoleARNAloneUsesDefault",
			env: map[string]string{
				"ALIBABA_CLOUD_ROLE_ARN": "acs:ram::1234567890123456:role/example-role",
			},
			wantType: "default",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := observeStorageLogs(t)
			for _, k := range allEnvKeys {
				t.Setenv(k, "")
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			cred, err := newAliyunCredential()
			credentialType := tt.wantType
			if tt.wantErr {
				credentialType = "oidc_role_arn"
			}
			wantFields := map[string]any{
				"credential_type":           credentialType,
				"env_access_key_id_set":     tt.env["ALIBABA_CLOUD_ACCESS_KEY_ID"] != "",
				"env_access_key_secret_set": tt.env["ALIBABA_CLOUD_ACCESS_KEY_SECRET"] != "",
				"oidc_token_file_set":       tt.env["ALIBABA_CLOUD_OIDC_TOKEN_FILE"] != "",
				"oidc_provider_arn_set":     tt.env["ALIBABA_CLOUD_OIDC_PROVIDER_ARN"] != "",
				"role_arn_set":              tt.env["ALIBABA_CLOUD_ROLE_ARN"] != "",
			}
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, cred)
				entries := logs.TakeAll()
				require.Len(t, entries, 1)
				assert.Equal(t, zapcore.WarnLevel, entries[0].Level)
				assert.Equal(t, "initialize aliyun credential failed", entries[0].Message)
				wantFields["error"] = err.Error()
				assert.Equal(t, wantFields, entries[0].ContextMap())
				return
			}

			require.NoError(t, err)
			require.NotNil(t, cred)
			assert.Equal(t, tt.wantType, lo.FromPtr(cred.GetType()))
			entries := logs.TakeAll()
			require.Len(t, entries, 1)
			assert.Equal(t, zapcore.InfoLevel, entries[0].Level)
			assert.Equal(t, "initialize aliyun credential", entries[0].Message)
			assert.Equal(t, wantFields, entries[0].ContextMap())

			if tt.wantAK != "" {
				model, err := cred.GetCredential()
				require.NoError(t, err)
				assert.Equal(t, tt.wantAK, lo.FromPtr(model.AccessKeyId))
				assert.Equal(t, tt.wantSK, lo.FromPtr(model.AccessKeySecret))
			}
		})
	}
}
