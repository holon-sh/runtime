package host

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const goModSeedEnv = "HOLON_GO_MOD_SEED"

type goCacheRequest struct {
	ID       int64  `json:"ID"`
	Command  string `json:"Command"`
	ActionID []byte `json:"ActionID,omitempty"`
	OutputID []byte `json:"OutputID,omitempty"`
	BodySize int64  `json:"BodySize,omitempty"`
}

type goCacheResponse struct {
	ID            int64    `json:"ID"`
	Err           string   `json:"Err,omitempty"`
	KnownCommands []string `json:"KnownCommands,omitempty"`
	Miss          bool     `json:"Miss,omitempty"`
	OutputID      []byte   `json:"OutputID,omitempty"`
	Size          int64    `json:"Size,omitempty"`
	DiskPath      string   `json:"DiskPath,omitempty"`
}

// ServeGoCache implements the Go [GOCACHEPROG] protocol over in and out, reading
// pre-warmed artifacts from seedDir and storing new artifacts in writeDir.
//
// [GOCACHEPROG]: https://pkg.go.dev/cmd/go/internal/cacheprog
func ServeGoCache(seedDir, writeDir string, in io.Reader, out io.Writer) error {
	dec := json.NewDecoder(bufio.NewReader(in))
	enc := json.NewEncoder(out)
	if err := enc.Encode(goCacheResponse{KnownCommands: []string{"get", "put", "close"}}); err != nil {
		return err
	}
	for {
		var req goCacheRequest
		if err := dec.Decode(&req); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		res := goCacheResponse{ID: req.ID}
		switch req.Command {
		case "close":
			return enc.Encode(res)
		case "get":
			res.OutputID, res.Size, res.DiskPath, res.Miss = lookupGoCache(req.ActionID, writeDir, seedDir)
		case "put":
			var body []byte
			if req.BodySize > 0 {
				if err := dec.Decode(&body); err != nil {
					return err
				}
			}
			var err error
			if res.DiskPath, err = putGoCache(writeDir, req.ActionID, req.OutputID, body); err != nil {
				res.Err = err.Error()
			}
		default:
			res.Err = "unsupported command: " + req.Command
		}
		if err := enc.Encode(res); err != nil {
			return err
		}
	}
}

func lookupGoCache(actionID []byte, dirs ...string) ([]byte, int64, string, bool) {
	if len(actionID) == 0 {
		return nil, 0, "", true
	}
	actHex := hex.EncodeToString(actionID)
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, actHex[:2], actHex+"-a"))
		if err != nil {
			continue
		}
		fields := strings.Fields(string(data))
		if len(fields) < 4 || fields[0] != "v1" || fields[1] != actHex || len(fields[2]) < 2 {
			continue
		}
		outID, err := hex.DecodeString(fields[2])
		size, sizeErr := strconv.ParseInt(fields[3], 10, 64)
		if err != nil || sizeErr != nil {
			continue
		}
		disk := filepath.Join(dir, fields[2][:2], fields[2]+"-d")
		if info, err := os.Stat(disk); err == nil && info.Size() == size {
			return outID, size, disk, false
		}
	}
	return nil, 0, "", true
}

func putGoCache(dir string, actionID, outputID, body []byte) (string, error) {
	if dir == "" || len(actionID) == 0 || len(outputID) == 0 {
		return "", errors.New("invalid cache put")
	}
	actHex, outHex := hex.EncodeToString(actionID), hex.EncodeToString(outputID)
	disk, err := writeCacheFile(filepath.Join(dir, outHex[:2]), outHex+"-d", body)
	if err != nil {
		return "", err
	}
	entry := fmt.Appendf(nil, "v1 %s %s %20d %20d\n", actHex, outHex, len(body), time.Now().UnixNano())
	if _, err := writeCacheFile(filepath.Join(dir, actHex[:2]), actHex+"-a", entry); err != nil {
		return "", err
	}
	return disk, nil
}

func writeCacheFile(dir, name string, data []byte) (dst string, err error) {
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(tmp.Name())
		}
	}()
	_, err = tmp.Write(data)
	if err = errors.Join(err, tmp.Close()); err != nil {
		return "", err
	}
	dst = filepath.Join(dir, name)
	return dst, os.Rename(tmp.Name(), dst)
}

func seedGoModCache() error {
	seed, dst := os.Getenv(goModSeedEnv), os.Getenv("GOMODCACHE")
	if seed == "" || dst == "" {
		return nil
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	cachePrefix := "cache" + string(filepath.Separator)
	return filepath.WalkDir(seed, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == seed {
			return err
		}
		rel, _ := filepath.Rel(seed, path)
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			if strings.Contains(entry.Name(), "@") && !strings.HasPrefix(rel, cachePrefix) {
				if err := os.Symlink(path, target); err != nil && !errors.Is(err, fs.ErrExist) {
					return err
				}
				return fs.SkipDir
			}
			return os.MkdirAll(target, 0o755)
		}
		if _, err := os.Lstat(target); err == nil {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
}
