package upload

import (
	"bufio"
	"os"
	"strings"

	"github.com/gphotosuploader/gphotos-uploader-cli/internal/log"
)

// ScanFileList returns the list of files to be uploaded, read from a text file with one path per
// line. Files are uploaded in the listed order. Include and exclude patterns are not applied,
// because the list already is the selection. Missing and already uploaded files are skipped.
func (job *UploadFolderJob) ScanFileList(listPath string, logger log.Logger) ([]FileItem, error) {
	list, err := os.Open(listPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = list.Close() }()

	var result []FileItem
	scanner := bufio.NewScanner(list)
	for scanner.Scan() {
		fp := strings.TrimRight(scanner.Text(), "\r")
		if strings.TrimSpace(fp) == "" {
			continue
		}

		fi, err := os.Stat(fp)
		if err != nil {
			logger.Failf("Skipping file '%s': %s", fp, err)
			continue
		}
		if fi.IsDir() {
			logger.Failf("Skipping '%s': it is a directory", fp)
			continue
		}

		if job.FileTracker.IsUploaded(fp) {
			logger.Debugf("Skipping already uploaded file '%s'.", fp)
			continue
		}

		albumName := job.albumName(RelativePath(job.SourceFolder, fp), fi.ModTime())
		logger.Debugf("Adding file '%s' to the upload list for album '%s'.", fp, albumName)
		result = append(result, FileItem{Path: fp, AlbumName: albumName})
	}

	return result, scanner.Err()
}
