package flows

import (
	actions_proto "www.velocidex.com/golang/velociraptor/actions/proto"
	config_proto "www.velocidex.com/golang/velociraptor/config/proto"
	"www.velocidex.com/golang/velociraptor/file_store/api"
	"www.velocidex.com/golang/velociraptor/logging"
)

// writeFileBuffer stores one upload packet in fd.
//
// The packets of an upload are not always stored in the order the
// client sent them. For example they can be received by different
// frontends, each of which writes to the shared file when its
// memcache filestore flushes. If each packet is appended in the
// order it is stored, the file ends up scrambled, and truncating the
// file on the first packet (Offset 0) removes any packets stored
// before it.
//
// Where the filestore supports it, each packet is therefore written
// at its own Offset, so the order does not matter and a retransmitted
// packet rewrites the same bytes:
//
//   - Uncompressed and sparse packets carry their offset in the
//     stored file. For a sparse upload the client packs the ranges
//     back to back and the .idx file maps them to the original file.
//
//   - Compressed packets carry their offset in the uncompressed
//     data. A filestore that stores them uncompressed (the memcache
//     filestore) writes them at that offset. A filestore that keeps
//     them compressed appends them as before, because their position
//     in the stored file depends on the order they arrive in.
//
// The file is not truncated on the first packet. Instead the Eof
// packet, which the client sends last, cuts the file to the upload's
// final size. This removes data left behind by an earlier, larger
// upload to the same path. All the packets of the upload lie below
// that size, so it is safe to do this in any order.
func writeFileBuffer(
	config_obj *config_proto.Config,
	fd api.FileWriter,
	file_buffer *actions_proto.FileBuffer) error {

	shrinker, ok := fd.(api.FileShrinker)
	if !ok {
		return appendFileBuffer(fd, file_buffer)
	}

	// Where this packet ends in the stored file.
	var end int64

	if file_buffer.UncompressedLength > 0 {
		updater, ok := fd.(api.CompressedUpdater)
		if !ok {
			return appendFileBuffer(fd, file_buffer)
		}

		err := updater.UpdateCompressed(file_buffer.Data,
			int64(file_buffer.Offset),
			int(file_buffer.UncompressedLength))
		if err != nil {
			return err
		}
		end = int64(file_buffer.Offset) +
			int64(file_buffer.UncompressedLength)

	} else {
		if len(file_buffer.Data) > 0 {
			err := fd.Update(file_buffer.Data, int64(file_buffer.Offset))
			if err != nil {
				return err
			}
		}
		end = int64(file_buffer.Offset) + int64(len(file_buffer.Data))
	}

	if file_buffer.Eof {
		// The data is already stored, so do not fail the upload if
		// the file can not be cut: at worst some old data remains
		// past the end.
		err := shrinker.ShrinkTo(end)
		if err != nil {
			logger := logging.GetLogger(config_obj, &logging.FrontendComponent)
			logger.Error("While cutting upload %v to its final size: %v",
				file_buffer.Pathspec.Path, err)
		}
	}

	return nil
}

// Append the packet to the file. This is only correct when packets
// are stored in the order the client sent them.
func appendFileBuffer(
	fd api.FileWriter, file_buffer *actions_proto.FileBuffer) (err error) {

	if file_buffer.Offset == 0 {
		// Truncate the file on first buffer received.
		err = fd.Truncate()
		if err != nil {
			return err
		}
	}

	if file_buffer.UncompressedLength > 0 {
		_, err = fd.WriteCompressed(file_buffer.Data,
			file_buffer.Offset,
			int(file_buffer.UncompressedLength))

	} else {
		// Write the actual data to the file.
		_, err = fd.Write(file_buffer.Data)
	}

	return err
}
