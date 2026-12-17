class Mylla < Formula
  desc "Live, attributed shared folder and encrypted file sharing for agents and people"
  homepage "https://github.com/srcfl/mylla"
  version "0.1.0"
  license "AGPL-3.0-only"

  on_macos do
    on_arm do
      url "https://github.com/srcfl/mylla/releases/download/v#{version}/mylla-#{version}-aarch64-apple-darwin.tar.gz"
      sha256 "REPLACE_WITH_ARM64_DARWIN_SHA256"
    end
    on_intel do
      url "https://github.com/srcfl/mylla/releases/download/v#{version}/mylla-#{version}-x86_64-apple-darwin.tar.gz"
      sha256 "REPLACE_WITH_X64_DARWIN_SHA256"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/srcfl/mylla/releases/download/v#{version}/mylla-#{version}-aarch64-unknown-linux-musl.tar.gz"
      sha256 "REPLACE_WITH_ARM64_LINUX_SHA256"
    end
    on_intel do
      url "https://github.com/srcfl/mylla/releases/download/v#{version}/mylla-#{version}-x86_64-unknown-linux-musl.tar.gz"
      sha256 "REPLACE_WITH_X64_LINUX_SHA256"
    end
  end

  def install
    bin.install "mylla"
  end

  service do
    run [opt_bin/"mylla", "daemon"]
    keep_alive true
    log_path var/"log/mylla.log"
    error_log_path var/"log/mylla.log"
  end

  test do
    assert_match "mylla #{version}", shell_output("#{bin}/mylla --version")
  end
end
