package storage

import "os"

// mkdirAllOS creates dir and all parents.
func mkdirAllOS(dir string) error {
	return os.MkdirAll(dir, 0755)
}

// readDirOS lists filenames in dir (sorted).
func readDirOS(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names, nil
}
