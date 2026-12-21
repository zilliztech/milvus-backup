package storage

import (
	"errors"
	"testing"

	aliyunCred "github.com/aliyun/credentials-go/credentials"
	aws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestResolveAliCredConfig(t *testing.T) {
	allEnvKeys := []string{
		"ALIBABA_CLOUD_ACCESS_KEY_ID",
		"ALIBABA_CLOUD_ACCESS_KEY_SECRET",
		"ALIBABA_CLOUD_OIDC_TOKEN_FILE",
		"ALIBABA_CLOUD_OIDC_PROVIDER_ARN",
		"ALIBABA_CLOUD_ROLE_ARN",
	}

	tests := []struct {
		name string
		env  map[string]string
		want *aliyunCred.Config
	}{
		{
			name: "NoEnvVarsUsesDefaultChain",
			want: nil,
		},
		{
			name: "OIDCTokenFileSelectsExplicitOIDC",
			env: map[string]string{
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE": "/var/run/secrets/tokens/oidc-token",
			},
			want: &aliyunCred.Config{Type: new("oidc_role_arn")},
		},
		{
			name: "OIDCProviderARNSelectsExplicitOIDC",
			env: map[string]string{
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
			},
			want: &aliyunCred.Config{Type: new("oidc_role_arn")},
		},
		{
			name: "StaticEnvTakesPrecedenceOverRRSA",
			env: map[string]string{
				"ALIBABA_CLOUD_ACCESS_KEY_ID":     "static-ak",
				"ALIBABA_CLOUD_ACCESS_KEY_SECRET": "static-sk",
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE":   "/var/run/secrets/tokens/oidc-token",
				"ALIBABA_CLOUD_OIDC_PROVIDER_ARN": "acs:ram::1234567890123456:oidc-provider/ack-rrsa-example",
			},
			want: nil,
		},
		{
			name: "PartialStaticEnvWithRRSASelectsExplicitOIDC",
			env: map[string]string{
				"ALIBABA_CLOUD_ACCESS_KEY_ID":   "static-ak-only",
				"ALIBABA_CLOUD_OIDC_TOKEN_FILE": "/var/run/secrets/tokens/oidc-token",
			},
			want: &aliyunCred.Config{Type: new("oidc_role_arn")},
		},
		{
			name: "RoleARNAloneUsesDefaultChain",
			env: map[string]string{
				"ALIBABA_CLOUD_ROLE_ARN": "acs:ram::1234567890123456:role/example-role",
			},
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, k := range allEnvKeys {
				t.Setenv(k, "")
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			assert.Equal(t, tt.want, resolveAliCredConfig())
		})
	}
}

func TestAliCredProviderRetrieve(t *testing.T) {
	fake := &fakeAliCred{
		credType: "oidc_role_arn",
		model: &aliyunCred.CredentialModel{
			AccessKeyId:     new("ak-1"),
			AccessKeySecret: new("sk-1"),
			SecurityToken:   new("sts-1"),
			ProviderName:    new("oidc_role_arn"),
		},
	}
	p := &aliCredProvider{cred: fake}

	got, err := p.Retrieve(t.Context())
	require.NoError(t, err)
	assert.Equal(t, aws.Credentials{
		AccessKeyID:     "ak-1",
		SecretAccessKey: "sk-1",
		SessionToken:    "sts-1",
	}, got)

	// Transient failure surfaces the underlying error without latching failure permanently.
	fake.err = errors.New("sts request timeout")
	got, err = p.Retrieve(t.Context())
	require.ErrorIs(t, err, fake.err)
	assert.Empty(t, got)

	// Recovery returns rotated session credentials.
	fake.err = nil
	fake.model = &aliyunCred.CredentialModel{
		AccessKeyId:     new("ak-2"),
		AccessKeySecret: new("sk-2"),
		SecurityToken:   new("sts-2"),
	}
	got, err = p.Retrieve(t.Context())
	require.NoError(t, err)
	assert.Equal(t, aws.Credentials{
		AccessKeyID:     "ak-2",
		SecretAccessKey: "sk-2",
		SessionToken:    "sts-2",
	}, got)
}
