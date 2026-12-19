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
		Binding:           ExternalSnapshotBinding{Format: ExternalTableFormat{Kind: "iceberg", AdapterVersion: "v1"}, TableIdentity: "table", VersionIdentity: "42", SchemaIdentity: "7", ConsistencyMode: "snapshot_at_start"},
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

func TestExternalScanDescriptorValidateRejectsCredentialMaterial(t *testing.T) {
	d := validExternalDescriptor()
	d.StorageProfileRef = "profile?token=secret"
	if !errors.Is(d.Validate(), ErrCredentialInDescriptor) {
		t.Fatalf("expected credential rejection, got %v", d.Validate())
	}
}

func TestExternalScanDescriptorValidateRejectsDuplicateSplits(t *testing.T) {
	d := validExternalDescriptor()
	d.Splits = append(d.Splits, d.Splits[0])
	if !errors.Is(d.Validate(), ErrInvalidDescriptor) {
		t.Fatalf("expected duplicate split rejection, got %v", d.Validate())
	}
}
