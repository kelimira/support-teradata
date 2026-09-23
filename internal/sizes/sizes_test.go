package sizes_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/sizes"
)

type rows [][2]string

func (r rows) Sizes(context.Context, string) ([][2]string, error) { return r, nil }

type broken struct{}

func (broken) Sizes(context.Context, string) ([][2]string, error) {
	return nil, errors.New("permission denied for view pg_publication_tables")
}

func TestSizesAreKeyedByQualifiedName(t *testing.T) {
	got, err := sizes.Sample(context.Background(), rows{{"public.orders", "20000"}, {"billing.invoices", "0"}}, "pub")
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"public.orders": 20000, "billing.invoices": 0}; !reflect.DeepEqual(got, want) {
		t.Errorf("sizes = %v, want %v", got, want)
	}
}

// A never-analysed table reports -1. Recording that as a size of zero would
// make any deletion from it an infinite proportion.
func TestAnUnknownSizeIsAbsentNotZero(t *testing.T) {
	got, err := sizes.Sample(context.Background(), rows{{"public.fresh", "-1"}, {"public.orders", "10"}}, "pub")
	if err != nil {
		t.Fatal(err)
	}
	if _, present := got["public.fresh"]; present {
		t.Error("an unknown size was recorded")
	}
	if got["public.orders"] != 10 {
		t.Errorf("public.orders = %d, want 10", got["public.orders"])
	}
}

func TestAFailedSampleIsAnErrorNotAnEmptyDatabase(t *testing.T) {
	if _, err := sizes.Sample(context.Background(), broken{}, "pub"); err == nil {
		t.Fatal("a failed query returned sizes")
	}
}

func TestAnUnreadableSizeIsAnError(t *testing.T) {
	if _, err := sizes.Sample(context.Background(), rows{{"public.orders", "many"}}, "pub"); err == nil {
		t.Fatal("an unparseable size was accepted")
	}
}
