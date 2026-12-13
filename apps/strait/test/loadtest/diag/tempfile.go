package diag

import "os"

func writeTemp(name string, data []byte) (string, error) {
	f, err := os.CreateTemp("", "loaddiag-"+name+"-*.pb.gz")
	if err != nil {
		return "", err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), f.Close()
}

func removeTemp(path string) { _ = os.Remove(path) }
