package sizes_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/sizes"
)

type rows [][3]string

func (r rows) Sizes(context.Context, string) ([][3]string, error) { return r, nil }

type broken struct{}

func (broken) Sizes(context.Context, string) ([][3]string, error) {
	return nil, errors.New("permission denied for view pg_publication_tables")
}

func TestSizesAreKeyedByQualifiedName(t *testing.T) {
	got, err := sizes.Sample(context.Background(), rows{{"public.orders", "20000", ""}, {"billing.invoices", "0", ""}}, "pub")
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"public.orders": 20000, "billing.invoices": 0}; !reflect.DeepEqual(got.Rows, want) {
		t.Errorf("sizes = %v, want %v", got, want)
	}
}

// A never-analysed table reports -1. Recording that as a size of zero would
// make any deletion from it an infinite proportion.
func TestAnUnknownSizeIsAbsentNotZero(t *testing.T) {
	got, err := sizes.Sample(context.Background(), rows{{"public.fresh", "-1", ""}, {"public.orders", "10", ""}}, "pub")
	if err != nil {
		t.Fatal(err)
	}
	if _, present := got.Rows["public.fresh"]; present {
		t.Error("an unknown size was recorded")
	}
	if got.Rows["public.orders"] != 10 {
		t.Errorf("public.orders = %d, want 10", got.Rows["public.orders"])
	}
}

func TestAFailedSampleIsAnErrorNotAnEmptyDatabase(t *testing.T) {
	if _, err := sizes.Sample(context.Background(), broken{}, "pub"); err == nil {
		t.Fatal("a failed query returned sizes")
	}
}

func TestAnUnreadableSizeIsAnError(t *testing.T) {
	if _, err := sizes.Sample(context.Background(), rows{{"public.orders", "many", ""}}, "pub"); err == nil {
		t.Fatal("an unparseable size was accepted")
	}
}

// Each estimate carries when PostgreSQL made it, and a table with no recorded
// vacuum or analyze carries none rather than a made-up time.
func TestEachEstimateSaysWhenItWasMade(t *testing.T) {
	got, err := sizes.Sample(context.Background(), rows{
		{"public.orders", "1000", "2026-09-24T11:58:00.123456Z"}, {"public.new", "5", ""},
	}, "pub")
	if err != nil {
		t.Fatal(err)
	}
	if at := got.EstimatedAt["public.orders"]; !at.Equal(time.Date(2026, 9, 24, 11, 58, 0, 123456000, time.UTC)) {
		t.Errorf("public.orders estimated at %v", at)
	}
	if _, ok := got.EstimatedAt["public.new"]; ok {
		t.Error("a table with no recorded analyze was given an estimate time")
	}
	if _, err := sizes.Sample(context.Background(), rows{{"public.orders", "1", "yesterday"}}, "pub"); err == nil {
		t.Error("an unreadable estimate time was accepted")
	}
}
