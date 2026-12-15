class DatastoreEmulator < Formula
  desc "Google Cloud Datastore emulator written in Rust"
  homepage "https://github.com/guibeira/datastore-emulator"
  license "MIT"
  version "0.1.15"

  on_macos do
    if Hardware::CPU.arm?
      url "https://github.com/guibeira/datastore-emulator/releases/download/v0.1.15/datastore-emulator-0.1.15-aarch64-apple-darwin.tar.gz"
      sha256 "111337512393fbfd1b8fa11b0365dc66e0d95441d149a56dd3159851366b5a2d"
    else
      url "https://github.com/guibeira/datastore-emulator/releases/download/v0.1.15/datastore-emulator-0.1.15-x86_64-apple-darwin.tar.gz"
      sha256 "51879ab840b5ea0fdcb27f096d49178f8d3571500b83c9bc673236065c578e62"
    end
  end

  on_linux do
    url "https://github.com/guibeira/datastore-emulator/releases/download/v0.1.15/datastore-emulator-0.1.15-x86_64-unknown-linux-gnu.tar.gz"
    sha256 "fb7cbaed096590b1dbb5041974bf06af9e8270df96cb9f946823c54c3e24b459"
  end

  def install
    bin.install "datastore-emulator"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/datastore-emulator --version")
  end
end
