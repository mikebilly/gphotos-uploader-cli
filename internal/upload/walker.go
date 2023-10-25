package upload

import (
    "bufio"
	"os"
	"path/filepath"
	"strings"

	"github.com/facebookgo/symwalk"

	"github.com/gphotosuploader/gphotos-uploader-cli/internal/log"
)

const defaultFileListPath = "/content/drive/MyDrive/gphotos-uploader/config-folder/filelist.txt"

// ScanFolderFromList reads file paths from the specified filelist.txt and returns the list of Items{} to be uploaded.
func (job *UploadFolderJob) ScanFolderFromList(logger log.Logger) ([]FileItem, error) {
	var result []FileItem

	fileList, err := os.Open(defaultFileListPath)
	if err != nil {
		return nil, err
	}
	defer fileList.Close()

	scanner := bufio.NewScanner(fileList)
	for scanner.Scan() {
		filePath := strings.TrimSpace(scanner.Text())

		if filePath == "" {
			continue // Skip empty lines
		}

		// Note: You might want to adjust this if your file paths are not relative to the source folder
		relativePath := RelativePath(job.SourceFolder, filePath)

		// check completed uploads db for previous uploads
		if job.FileTracker.IsUploaded(filePath) {
			logger.Debugf("Skipping already uploaded file '%s'.", filePath)
			continue
		}

		logger.Debugf("Adding file '%s' to the upload list for album '%s'.", filePath, job.albumName(relativePath))

		// set file upload Options depending on folder upload Options
		result = append(result, FileItem{
			Path:      filePath,
			AlbumName: job.albumName(relativePath),
		})
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return result, nil
}

// RelativePath returns a path relative to the base.
// If a relative path could not be calculated or it contains ' ../`,
// returns the original path.
func RelativePath(base string, path string) string {
	rp, err := filepath.Rel(base, path)
	if err != nil {
		return path
	}
	if strings.HasPrefix(rp, "../") {
		return path
	}
	return rp
}