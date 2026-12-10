package flows_test

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	actions_proto "www.velocidex.com/golang/velociraptor/actions/proto"
	config_proto "www.velocidex.com/golang/velociraptor/config/proto"
	"www.velocidex.com/golang/velociraptor/constants"
	crypto_proto "www.velocidex.com/golang/velociraptor/crypto/proto"
	"www.velocidex.com/golang/velociraptor/file_store"
	file_store_api "www.velocidex.com/golang/velociraptor/file_store/api"
	"www.velocidex.com/golang/velociraptor/file_store/directory"
	"www.velocidex.com/golang/velociraptor/file_store/memcache"
	"www.velocidex.com/golang/velociraptor/flows"
	"www.velocidex.com/golang/velociraptor/paths"
	"www.velocidex.com/golang/velociraptor/utils"
)

const uploadChunkSize = 7

var (
	// The order the client sends the packets in.
	uploadInOrder = []int{0, 1, 2, 3, 4, 5, 6}

	// The first packet arrives late, the Eof packet arrives before
	// the last data packets, and packet 1 arrives twice.
	uploadOutOfOrder = []int{3, 1, 6, 4, 0, 2, 5, 1}
)

// 40 bytes: five full 7 byte packets and a final 5 byte packet.
func uploadTestData() []byte {
	data := make([]byte, 40)
	for i := range data {
		data[i] = byte('A' + (i*7)%26)
	}
	return data
}

// The packets a client sends for data: one per chunk, then an empty
// Eof packet (see uploads/client_uploader.go).
func (self *ServerTestSuite) makeUploadPackets(
	data []byte, compress bool) []*actions_proto.FileBuffer {
	pathspec := &actions_proto.PathSpec{
		Path:       "/tmp/foobar",
		Components: []string{"tmp", "foobar"},
		Accessor:   "file",
	}

	var packets []*actions_proto.FileBuffer
	for offset := 0; offset < len(data); offset += uploadChunkSize {
		end := offset + uploadChunkSize
		if end > len(data) {
			end = len(data)
		}
		chunk := data[offset:end]

		packet := &actions_proto.FileBuffer{
			Pathspec:   pathspec,
			Offset:     uint64(offset),
			Size:       uint64(len(data)),
			StoredSize: uint64(end),
			Data:       chunk,
			DataLength: uint64(len(chunk)),
		}
		if compress {
			compressed, err := utils.Compress(chunk)
			require.NoError(self.T(), err)
			packet.Data = compressed
			packet.UncompressedLength = uint64(len(chunk))
		}
		packets = append(packets, packet)
	}

	return append(packets, &actions_proto.FileBuffer{
		Pathspec:   pathspec,
		Offset:     uint64(len(data)),
		Size:       uint64(len(data)),
		StoredSize: uint64(len(data)),
		Eof:        true,
	})
}

// Process each packet with its own flow runner, as separate POSTs
// from the client would be. send() may run in its own goroutine, so
// it uses assert rather than require, which must only be called from
// the test's goroutine.
func (self *ServerTestSuite) sendUploadPackets(
	flow_id string, packets []*actions_proto.FileBuffer,
	order []int, concurrent bool) {

	send := func(packet *actions_proto.FileBuffer) {
		runner := flows.NewFlowRunner(self.Ctx, self.ConfigObj)
		err := runner.ProcessSingleMessage(self.Ctx,
			&crypto_proto.VeloMessage{
				Source:     self.client_id,
				SessionId:  flow_id,
				RequestId:  constants.TransferWellKnownFlowId,
				FileBuffer: packet,
			})
		assert.NoError(self.T(), err)
		runner.Close(self.Ctx)
	}

	wg := &sync.WaitGroup{}
	for _, idx := range order {
		packet := packets[idx]
		if !concurrent {
			send(packet)
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			send(packet)
		}()
	}
	wg.Wait()
}

func (self *ServerTestSuite) uploadPath(flow_id string) file_store_api.FSPathSpec {
	return paths.NewFlowPathManager(self.client_id, flow_id).GetUploadsFile(
		"file", "/tmp/foobar", []string{"tmp", "foobar"}).Path()
}

func (self *ServerTestSuite) requireStoredUpload(
	flow_id string, expected []byte, stored_compressed bool) {
	file_store_factory := file_store.GetFileStore(self.ConfigObj)
	path := self.uploadPath(flow_id)

	reader, err := file_store_factory.ReadFile(path)
	require.NoError(self.T(), err)
	defer reader.Close()

	stored, err := io.ReadAll(reader)
	require.NoError(self.T(), err)
	require.Equal(self.T(), string(expected), string(stored))

	stat, err := file_store_factory.StatFile(path)
	require.NoError(self.T(), err)
	require.Equal(self.T(), int64(len(expected)), stat.Size())

	// A file that is stored compressed has a chunk index.
	chunk_index, err := file_store_factory.ReadFile(
		path.SetType(file_store_api.PATH_TYPE_FILESTORE_CHUNK_INDEX))
	if err == nil {
		chunk_index.Close()
	}
	require.Equal(self.T(), stored_compressed, err == nil)
}

func (self *ServerTestSuite) checkUpload(
	compress bool, order []int, concurrent, stored_compressed bool) {
	flow_id, err := self.createArtifactCollection()
	require.NoError(self.T(), err)

	data := uploadTestData()
	self.sendUploadPackets(
		flow_id, self.makeUploadPackets(data, compress), order, concurrent)
	self.requireStoredUpload(flow_id, data, stored_compressed)
}

// Run cb with the filestore replaced by one that stores its files in
// a temporary directory.
func (self *ServerTestSuite) withFileStore(
	new_file_store func(ctx context.Context,
		config_obj *config_proto.Config) file_store_api.FileStore,
	cb func()) {
	config_obj := proto.Clone(self.ConfigObj).(*config_proto.Config)
	config_obj.Datastore.FilestoreDirectory = self.T().TempDir()

	ctx, cancel := context.WithCancel(self.Ctx)
	defer cancel()

	old_file_store := file_store.GetFileStore(self.ConfigObj)
	new_impl := new_file_store(ctx, config_obj)
	file_store.OverrideFilestoreImplementation(self.ConfigObj, new_impl)
	defer func() {
		new_impl.Close()
		file_store.OverrideFilestoreImplementation(
			self.ConfigObj, old_file_store)
	}()

	cb()
}

func newDirectoryFileStore(ctx context.Context,
	config_obj *config_proto.Config) file_store_api.FileStore {
	return directory.NewDirectoryFileStore(config_obj)
}

// The memcache filestore over a directory filestore, as used by
// MemcacheFileDataStore and RemoteFileDataStore.
func newMemcacheFileStore(ctx context.Context,
	config_obj *config_proto.Config) file_store_api.FileStore {
	return memcache.NewMemcacheFileStore(ctx, config_obj)
}

func (self *ServerTestSuite) TestUploadBufferOutOfOrder() {
	self.checkUpload(false, uploadOutOfOrder, false, false)
}

func (self *ServerTestSuite) TestUploadBufferOutOfOrderDirectory() {
	self.withFileStore(newDirectoryFileStore, func() {
		self.checkUpload(false, uploadOutOfOrder, true, false)
	})
}

// The memcache filestore stores compressed packets uncompressed, so
// they can be stored out of order as well.
func (self *ServerTestSuite) TestUploadBufferOutOfOrderMemcache() {
	for _, compress := range []bool{false, true} {
		self.withFileStore(newMemcacheFileStore, func() {
			self.checkUpload(compress, uploadOutOfOrder, true, false)
		})
	}
}

// Filestores that keep compressed packets compressed still append
// them, so the packets must arrive in order.
func (self *ServerTestSuite) TestUploadBufferCompressedInOrder() {
	self.checkUpload(true, uploadInOrder, false, true)

	self.withFileStore(newDirectoryFileStore, func() {
		self.checkUpload(true, uploadInOrder, false, true)
	})
}

// Data left from an earlier, larger upload to the same path must not
// survive a new upload.
func (self *ServerTestSuite) TestUploadBufferOutOfOrderStaleData() {
	flow_id, err := self.createArtifactCollection()
	require.NoError(self.T(), err)

	fd, err := file_store.GetFileStore(self.ConfigObj).WriteFile(
		self.uploadPath(flow_id))
	require.NoError(self.T(), err)
	_, err = fd.Write([]byte("stale data that is longer than the new upload..."))
	require.NoError(self.T(), err)
	require.NoError(self.T(), fd.Close())

	data := uploadTestData()
	self.sendUploadPackets(
		flow_id, self.makeUploadPackets(data, false), uploadOutOfOrder, false)
	self.requireStoredUpload(flow_id, data, false)
}

// A filestore whose writers fail to shrink files.
type failingShrinkFileStore struct {
	file_store_api.FileStore
}

func (self failingShrinkFileStore) WriteFile(
	path file_store_api.FSPathSpec) (file_store_api.FileWriter, error) {
	fd, err := self.FileStore.WriteFile(path)
	if err != nil {
		return nil, err
	}
	return failingShrinkWriter{fd}, nil
}

type failingShrinkWriter struct {
	file_store_api.FileWriter
}

func (self failingShrinkWriter) ShrinkTo(size int64) error {
	return errors.New("ShrinkTo failed")
}

// If cutting the file to its final size fails on the Eof packet, the
// upload must still be recorded in the flow's upload metadata.
func (self *ServerTestSuite) TestUploadBufferShrinkFails() {
	flow_id, err := self.createArtifactCollection()
	require.NoError(self.T(), err)

	data := uploadTestData()
	func() {
		old_file_store := file_store.GetFileStore(self.ConfigObj)
		file_store.OverrideFilestoreImplementation(
			self.ConfigObj, failingShrinkFileStore{old_file_store})
		defer file_store.OverrideFilestoreImplementation(
			self.ConfigObj, old_file_store)

		self.sendUploadPackets(
			flow_id, self.makeUploadPackets(data, false), uploadOutOfOrder, false)
	}()

	self.requireStoredUpload(flow_id, data, false)
	self.RequiredFilestoreContains(
		paths.NewFlowPathManager(self.client_id, flow_id).UploadMetadata(),
		`"uploaded_size":40`)
}
