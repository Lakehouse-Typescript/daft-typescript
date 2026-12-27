import test from "node:test";
import assert from "node:assert/strict";
import * as ffmpeg from "../../ffmpeg-typescript/dist/index.js";
import * as magick from "../../imagemagick-typescript/dist/index.js";
import {
  fromColumns,
  col,
  decodeVideo,
  decodeAudio,
  decodeImage,
} from "daft-typescript";

test("FFmpeg MP4 and FLAC become frames and samples", async () => {
  const movie = ffmpeg.testSource({
    width: 16,
    height: 16,
    frameRate: 4,
    duration: 1,
  });
  const audio = ffmpeg.sine({
    frequency: 220,
    sampleRate: 8000,
    duration: 0.5,
  });
  const mp4 = ffmpeg.encode(
    { video: movie },
    { format: "mp4", videoCodec: "h264" },
  );
  const flac = ffmpeg.encode({ audio }, { format: "flac" });
  const data = fromColumns({ mp4: [mp4], flac: [flac] })
    .withColumns({
      film: decodeVideo("mp4", { codec: ffmpeg }),
      sound: decodeAudio("flac", { codec: ffmpeg }),
    })
    .select(
      col("film").video.metadata().alias("v"),
      col("sound").audio.metadata().alias("a"),
      col("film").video.frames({ every: 2, timestamps: true }).alias("frames"),
      col("sound").audio.resample(4000).audio.samples().alias("samples"),
    );
  const [row] = await data.collect();
  assert.deepEqual(row.v, {
    width: 16,
    height: 16,
    frameRate: 4,
    duration: 1,
    frames: 4,
  });
  assert.deepEqual(row.a, {
    channels: 1,
    sampleRate: 8000,
    duration: 0.5,
    frames: 4000,
  });
  assert.equal(row.samples.length, 2000);
  assert.deepEqual(
    row.frames.map((f) => f.timestamp),
    [0, 0.5],
  );
  assert.deepEqual(
    row.frames[1].frame.data,
    ffmpeg.decode(mp4).video.frames[2],
  );
  await assert.rejects(
    fromColumns({ m: [mp4] })
      .select(decodeVideo("m", { codec: ffmpeg, maxFrames: 2 }))
      .collect(),
    /frame count/,
  );
});

test("ImageMagick TIFF through tensors and PNG encoding", async () => {
  const input = magick.Image.gradient(10, 6, "red", "blue", "horizontal");
  const df = fromColumns({ data: [input.encode("tiff")] })
    .withColumn("im", decodeImage("data", { codec: magick }))
    .select(
      col("im").image.toTensor({ channels: 4 }).alias("tensor"),
      col("im").image.encode("png", 90, magick).alias("png"),
    );
  const [r] = await df.collect();
  assert.deepEqual(r.tensor.shape, [6, 10, 4]);
  assert.deepEqual(magick.decode(r.png).data, input.data);
});
