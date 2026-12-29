package cli

import (
	"context"
	"strconv"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/units"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/blob"
)

type commandBlobStats struct {
	raw    bool
	prefix string

	jo  jsonOutput
	out textOutput
}

func (c *commandBlobStats) setup(svc appServices, parent commandParent) {
	cmd := parent.Command("stats", "Blob statistics. With --json, sizes are in bytes. Histogram ranges include the lower bound "+
		"and exclude the upper bound. The last range has no upper bound.")
	cmd.Flag("raw", "Show sizes in bytes in text output").Short('r').BoolVar(&c.raw)
	cmd.Flag("prefix", "Blob name prefix").StringVar(&c.prefix)
	cmd.Action(svc.directRepositoryReadAction(c.run))
	c.jo.setup(svc, cmd)
	c.out.setup(svc)
}

type blobSizeBucket struct {
	MinBytes          int64 `json:"minBytes"`
	MaxBytesExclusive int64 `json:"maxBytesExclusive,omitempty"`
	Count             int64 `json:"count"`
	TotalBytes        int64 `json:"totalBytes"`
}

type blobStats struct {
	Count        int64            `json:"count"`
	TotalBytes   int64            `json:"totalBytes"`
	AverageBytes int64            `json:"averageBytes"`
	Histogram    []blobSizeBucket `json:"histogram"`
}

func newBlobStats() blobStats {
	var (
		stats blobStats
		lower int64
		upper int64 = 10
	)

	for range 8 {
		stats.Histogram = append(stats.Histogram, blobSizeBucket{MinBytes: lower, MaxBytesExclusive: upper})
		lower = upper
		upper *= 10
	}

	stats.Histogram = append(stats.Histogram, blobSizeBucket{MinBytes: lower})

	return stats
}

func (s *blobStats) add(size int64) {
	s.Count++
	s.TotalBytes += size

	for i := range s.Histogram {
		b := &s.Histogram[i]
		if b.MaxBytesExclusive == 0 || size < b.MaxBytesExclusive {
			b.Count++
			b.TotalBytes += size

			return
		}
	}
}

func (c *commandBlobStats) run(ctx context.Context, rep repo.DirectRepository) error {
	stats := newBlobStats()

	if err := rep.BlobReader().ListBlobs(
		ctx,
		blob.ID(c.prefix),
		func(b blob.Metadata) error {
			stats.add(b.Length)

			if stats.Count%10000 == 0 {
				log(ctx).Infof("Got %v blobs...", stats.Count)
			}

			return nil
		},
	); err != nil {
		return errors.Wrap(err, "error listing blobs")
	}

	if stats.Count > 0 {
		stats.AverageBytes = stats.TotalBytes / stats.Count
	}

	if c.jo.jsonOutput {
		c.out.printStdout("%s\n", c.jo.jsonBytes(stats))
	} else {
		c.printStats(stats)
	}

	return nil
}

func (c *commandBlobStats) printStats(stats blobStats) {
	sizeToString := units.BytesString[int64]
	if c.raw {
		sizeToString = func(l int64) string {
			return strconv.FormatInt(l, 10)
		}
	}

	c.out.printStdout("Count: %v\n", stats.Count)
	c.out.printStdout("Total: %v\n", sizeToString(stats.TotalBytes))

	if stats.Count == 0 {
		return
	}

	c.out.printStdout("Average: %v\n", sizeToString(stats.AverageBytes))
	c.out.printStdout("Histogram:\n\n")

	for _, b := range stats.Histogram {
		if b.MaxBytesExclusive == 0 {
			if b.Count > 0 {
				c.out.printStdout("%9v at least %v (total %v)\n", b.Count, sizeToString(b.MinBytes), sizeToString(b.TotalBytes))
			}

			continue
		}

		c.out.printStdout("%9v between %v and %v (total %v)\n",
			b.Count,
			sizeToString(b.MinBytes),
			sizeToString(b.MaxBytesExclusive),
			sizeToString(b.TotalBytes),
		)
	}
}
