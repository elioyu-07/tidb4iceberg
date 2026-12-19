package scanapi

import (
	"errors"
	"testing"
)

func validExternalDescriptor() ExternalScanDescriptor {
	return ExternalScanDescriptor{
		ProtocolVersion:   DescriptorVersion,
		QueryID:           "q1",
		FragmentID:        "f1",
		Binding:           ExternalSnapshotBinding{Format: ExternalTableFormat{Kind: "iceberg", AdapterVersion: "v1"}, VersionIdentity: "42", SchemaIdentity: "7"},
		StorageProfileRef: "profile-1",
		Splits:            []ExternalScanSplit{{ID: "s1", FileURI: "s3://bucket/file.parquet", FileFormat: "parquet"}},
	}
}

func TestExternalScanDescriptorValidate(t *testing.T) {
	d := validExternalDescriptor()
	if err := d.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestExternalScanDescriptorValidateRejectsUnsupportedVersion(t *testing.T) {
	d := validExternalDescriptor()
	d.ProtocolVersion++
	if !errors.Is(d.Validate(), ErrUnsupportedDescriptor) {
		t.Fatalf("expected unsupported version, got %v", d.Validate())
	}
}

func TestExternalScanDescriptorValidateRejectsMissingFormat(t *testing.T) {
	d := validExternalDescriptor()
	d.Binding.Format.Kind = ""
	if !errors.Is(d.Validate(), ErrMissingExternalFormat) {
		t.Fatalf("expected missing format, got %v", d.Validate())
	}
}
