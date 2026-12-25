package cfg

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/zilliztech/milvus-backup/internal/cfg/param"
)

var (
	providers = []string{
		ProviderLocal, ProviderMinio, ProviderS3, ProviderAWS,
		ProviderGCP, ProviderGCPNative, ProviderAzure,
		ProviderAliyun, ProviderTencent, ProviderHwc,
	}

	transferModes = []string{TransferAuto, TransferDirect, TransferStreaming}

	tlsModes = []string{TLSDisabled, TLSServer, TLSMutual}

	// v1TLSModes is what v1 called each mode, kept only to explain the value a
	// config copied from a v1 file still carries.
	v1TLSModes = map[string]string{"0": TLSDisabled, "1": TLSServer, "2": TLSMutual}

	// authTypes lists the authentication types each provider accepts. Anything
	// not listed is rejected rather than silently ignored, because a credential
	// a provider cannot use is always a configuration mistake.
	authTypes = map[string][]string{
		ProviderAzure:     {AuthSharedKey, AuthDefault},
		ProviderGCPNative: {AuthServiceAccount, AuthDefault},
	}
	// s3AuthTypes applies to every S3-compatible provider.
	s3AuthTypes = []string{AuthStatic, AuthIAM, AuthDefault}
)

// field is a resolved parameter that can report the key it was declared with
// and whether anything set it explicitly.
type field interface {
	ConfigKeys() []string
	IsDefault() bool
}

// keyOf returns the config file key a parameter is spelled with, for use in
// error messages.
func keyOf(f field) string { return cmp.Or(f.ConfigKeys()...) }

// Validate reports every problem in the resolved configuration at once, so a
// broken file takes one round trip to fix rather than one per mistake.
func (c *Config) Validate() error {
	return errors.Join(
		c.Milvus.validate(),
		c.Milvus.Storage.validate(),
		c.Backup.Storage.validate(),
		c.Backup.validate(),
		c.Restore.validate(),
		c.Transfer.validate(),
	)
}

func (c *MilvusConfig) validate() error {
	errs := []error{validatePort(&c.Grpc.Port), validateTLSMode(&c.Grpc.TLSMode)}

	// v1 quietly downgraded mutual TLS to server TLS when the client key pair
	// was missing. v2 is a new schema, so the deprecation is settled here.
	if c.Grpc.TLSMode.Val == TLSMutual && (c.Grpc.MTLSCertPath.Val == "" || c.Grpc.MTLSKeyPath.Val == "") {
		errs = append(errs, fmt.Errorf("cfg: %s and %s are required when %s is %q",
			keyOf(&c.Grpc.MTLSCertPath), keyOf(&c.Grpc.MTLSKeyPath), keyOf(&c.Grpc.TLSMode), TLSMutual))
	}

	errs = append(errs, validateEndpoint(&c.Rest.Endpoint), validateEndpoint(&c.Management.Endpoint))
	errs = append(errs, c.validateRestTLS())

	if len(c.Etcd.Endpoints.Val) == 0 {
		errs = append(errs, fmt.Errorf("cfg: %s: at least one endpoint is required", cmp.Or(c.Etcd.Endpoints.Keys...)))
	}

	return errors.Join(errs...)
}

// validateRestTLS checks the REST TLS settings against the endpoint they apply
// to. The client key pair has to come as a pair, and TLS settings on a
// plaintext endpoint are rejected: nothing inherits into one, so a value there
// was written by hand and would be silently ignored.
func (c *MilvusConfig) validateRestTLS() error {
	var errs []error

	if (c.Rest.MTLSCertPath.Val == "") != (c.Rest.MTLSKeyPath.Val == "") {
		errs = append(errs, fmt.Errorf("cfg: %s and %s must be set together",
			keyOf(&c.Rest.MTLSCertPath), keyOf(&c.Rest.MTLSKeyPath)))
	}

	if c.restHasScheme("http://") {
		for _, f := range []*param.Value[string]{
			&c.Rest.CACertPath, &c.Rest.ServerName, &c.Rest.MTLSCertPath, &c.Rest.MTLSKeyPath,
		} {
			if f.Val != "" {
				errs = append(errs, fmt.Errorf("cfg: %s is set but the REST endpoint %q is not https",
					keyOf(f), c.RestEndpoint()))
			}
		}
	}

	return errors.Join(errs...)
}

func (c *BackupConfig) validate() error {
	return errors.Join(
		validatePositive(&c.Concurrency.Collections),
		validatePositive(&c.Concurrency.Segments),
	)
}

func (c *RestoreConfig) validate() error {
	return errors.Join(
		c.Persistence.Storage.validate(),
		validatePositive(&c.Concurrency.Collections),
		validatePositive(&c.Concurrency.ImportJobs),
		validatePositive(&c.MaxSegmentsPerImportJob),
	)
}

func (c *TransferConfig) validate() error {
	return errors.Join(
		validateEnum(&c.Mode, transferModes),
		validatePositive(&c.Concurrency),
		validatePositive(&c.MultipartCopyThresholdMiB),
	)
}

func (c *StorageConfig) validate() error {
	if err := validateEnum(&c.Provider, providers); err != nil {
		// Without a provider, nothing below can be judged.
		return err
	}

	provider := c.Provider.Val
	if provider == ProviderLocal {
		// Local storage is a directory: it has no endpoint and no credentials,
		// so there is no Milvus-view endpoint to override either.
		if c.MilvusAddress.Val != "" {
			return fmt.Errorf("cfg: %s does not apply to the local provider", keyOf(&c.MilvusAddress))
		}
		if c.CACertPath.Val != "" {
			return fmt.Errorf("cfg: %s does not apply to the local provider", keyOf(&c.CACertPath))
		}
		return nil
	}

	errs := []error{validatePort(&c.Port)}

	// The Milvus-view endpoint override is a bare host: the snapshot URI it is
	// written into already carries the scheme.
	if strings.Contains(c.MilvusAddress.Val, "://") {
		errs = append(errs, fmt.Errorf("cfg: %s must be a host, not a URL: %q",
			keyOf(&c.MilvusAddress), c.MilvusAddress.Val))
	}
	if c.MilvusPort.Val != 0 {
		if c.MilvusAddress.Val == "" {
			errs = append(errs, fmt.Errorf("cfg: %s requires %s to be set",
				keyOf(&c.MilvusPort), keyOf(&c.MilvusAddress)))
		}
		errs = append(errs, validatePort(&c.MilvusPort))
	}

	switch {
	case provider == ProviderAzure && c.AccountName.Val == "":
		errs = append(errs, fmt.Errorf("cfg: %s is required for the azure provider", keyOf(&c.AccountName)))
	case provider != ProviderAzure && !c.AccountName.IsDefault():
		errs = append(errs, fmt.Errorf("cfg: %s only applies to the azure provider, but %s is %q",
			keyOf(&c.AccountName), keyOf(&c.Provider), provider))
	}

	if provider != ProviderAzure && !c.SourceSASToken.IsDefault() {
		errs = append(errs, fmt.Errorf("cfg: %s only applies to the azure provider, but %s is %q",
			keyOf(&c.SourceSASToken), keyOf(&c.Provider), provider))
	}

	// localPath names the directory Milvus resolves against, which only exists
	// for local storage; anywhere else it is a mistake, not a hint.
	if !c.LocalPath.IsDefault() {
		errs = append(errs, fmt.Errorf("cfg: %s only applies to the local provider, but %s is %q",
			keyOf(&c.LocalPath), keyOf(&c.Provider), provider))
	}

	// caCertPath reaches the S3-compatible and azure clients, whose endpoints
	// may present a certificate signed outside the system pool. The GCS
	// endpoints are public services whose certificates the system pool
	// already verifies, so there is nothing for a private CA to do there.
	if c.CACertPath.Val != "" {
		switch provider {
		case ProviderGCP, ProviderGCPNative:
			errs = append(errs, fmt.Errorf("cfg: %s does not apply to the %s provider", keyOf(&c.CACertPath), provider))
		case ProviderAzure:
			// The blob service URL is always https, so there is no useSSL to
			// require.
		default:
			if !c.UseSSL.Val {
				errs = append(errs, fmt.Errorf("cfg: %s requires %s",
					keyOf(&c.CACertPath), keyOf(&c.UseSSL)))
			}
		}
	}

	errs = append(errs, c.Auth.validate(provider))

	return errors.Join(errs...)
}

func (c *StorageAuthConfig) validate(provider string) error {
	allowed, ok := authTypes[provider]
	if !ok {
		allowed = s3AuthTypes
	}
	if err := validateEnum(&c.Type, allowed); err != nil {
		return fmt.Errorf("%w (provider %s)", err, provider)
	}

	var (
		static  = []field{&c.AccessKeyID, &c.SecretAccessKey, &c.SessionToken}
		azure   = []field{&c.AccountKey}
		gcp     = []field{&c.CredentialsFile}
		iam     = []field{&c.Endpoint}
		errs    []error
		applies []field
	)

	switch c.Type.Val {
	case AuthStatic:
		applies = static
		errs = append(errs, validateRequired(&c.AccessKeyID), validateRequired(&c.SecretAccessKey))
	case AuthSharedKey:
		applies = azure
		errs = append(errs, validateRequired(&c.AccountKey))
	case AuthServiceAccount:
		applies = gcp
		errs = append(errs, validateRequired(&c.CredentialsFile))
	case AuthIAM:
		// The endpoint is optional: AWS and GCP read instance metadata from a
		// well-known address, while MinIO needs one configured.
		applies = iam
	case AuthDefault:
		// The provider SDK resolves credentials on its own.
	}

	all := slices.Concat(static, azure, gcp, iam)
	for _, f := range all {
		if slices.Contains(applies, f) || f.IsDefault() {
			continue
		}
		errs = append(errs, fmt.Errorf("cfg: %s does not apply when %s is %q", keyOf(f), keyOf(&c.Type), c.Type.Val))
	}

	return errors.Join(errs...)
}

// validateTLSMode names the v2 spelling when the value is one of the numbers
// v1 copied from the Milvus server side parameter.
func validateTLSMode(val *param.Value[string]) error {
	err := validateEnum(val, tlsModes)
	if err == nil {
		return nil
	}

	if mode, ok := v1TLSModes[val.Val]; ok {
		return fmt.Errorf("cfg: %s: %q is the v1 spelling of this mode, write it as %q", keyOf(val), val.Val, mode)
	}

	return err
}

// validateEnum normalises val to the canonical spelling of the allowed value
// it matches, so "SharedKey" and "sharedKey" name the same thing.
func validateEnum(val *param.Value[string], allowed []string) error {
	for _, a := range allowed {
		if strings.EqualFold(val.Val, a) {
			val.Val = a
			return nil
		}
	}

	return fmt.Errorf("cfg: %s: invalid value %q, want one of: %s", keyOf(val), val.Val, strings.Join(allowed, ", "))
}

func validateRequired(val *param.Value[string]) error {
	if val.Val != "" {
		return nil
	}

	return fmt.Errorf("cfg: %s is required", keyOf(val))
}

func validatePositive[T int | int64](val *param.Value[T]) error {
	if val.Val > 0 {
		return nil
	}

	return fmt.Errorf("cfg: %s: invalid value %d, want a positive number", keyOf(val), val.Val)
}

func validatePort(val *param.Value[int]) error {
	if port := val.Val; port < 1 || port > 65535 {
		return fmt.Errorf("cfg: %s: invalid port %d, want 1-65535", keyOf(val), port)
	}

	return nil
}

// validateEndpoint accepts an empty endpoint, which means "derive it" or "not
// used", and otherwise requires an absolute http(s) URL.
func validateEndpoint(val *param.Value[string]) error {
	if val.Val == "" {
		return nil
	}

	u, err := url.Parse(val.Val)
	if err != nil {
		return fmt.Errorf("cfg: %s: invalid URL %q: %w", keyOf(val), val.Val, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("cfg: %s: invalid URL %q, want an absolute http(s) URL such as http://localhost:9091", keyOf(val), val.Val)
	}

	return nil
}
