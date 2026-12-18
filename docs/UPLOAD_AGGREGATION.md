# Plexo Multi-NIC Upload Aggregation Guide

Plexo binds each TCP socket at the OS adapter level (`IP_UNICAST_IF` on Windows via `ws2_32.dll`/`iphlpapi.dll`, `SO_BINDTODEVICE` on Linux, `localAddress` on macOS). Once bound, **both downloads and uploads** route over the chosen NICs.

However, **whether a single file upload can use multiple NICs at once depends on the destination server's protocol**:

- **Downloads** almost always work across multiple NICs because HTTP servers natively support stateless `Range: bytes=start-end` requests.
- **Uploads** can only split a single file across multiple TCP connections (and thus multiple public IPs/NICs) if the receiving API supports **stateless/parallel part uploads** (e.g. S3 `UploadPart`, Hugging Face LFS multipart, Azure `Put Block`, tus `Upload-Concat`, or `Content-Range` chunk receivers).

---

## Provider Compatibility Matrix

| Provider ID | Destination | Single-File Multi-NIC Aggregation? | Multi-File / Folder Multi-NIC Aggregation? | Recommended Part Size & Constraints |
| :--- | :--- | :--- | :--- | :--- |
| `s3` | AWS S3, Cloudflare R2, MinIO, Backblaze B2 S3, DO Spaces, GCS XML | **Yes** (parallel `UploadPart`) | **Yes** | `8 MiB` default (`>= 5 MiB` min except final part; max 10,000 parts). Supports SigV4 creds or presigned `partUrls[]`. |
| `huggingface` | Hugging Face Hub (Models / Datasets / Spaces) | **Yes** (LFS presigned S3 multipart) | **Yes** | `16 MiB` default (`>= 5 MiB`). Automatically detects LFS vs inline regular commit. |
| `azure-blob` | Azure Blob Storage (`Put Block` + `Put Block List`) | **Yes** | **Yes** | `8 MiB` default. Supports SAS URL or `accountName` + `container` + `sasToken`. |
| `tus` | tus.io v1.0.0 servers | **Yes** (when server advertises `concatenation` extension) | **Yes** | Auto-probes `OPTIONS` `Tus-Extension`; falls back to sequential `PATCH` with NIC failover. |
| `chunked-put` | Custom chunked servers / Nextcloud v2 / WebDAV | **Yes** | **Yes** | Sends `Content-Range: bytes start-end/total` and optional templated `{partNumber}` URLs + `finalizeUrl`. |
| `kaggle` | Kaggle Datasets & Models (`/api/v1/blobs/upload` -> GCS) | **No** (sequential per file + NIC failover) | **Yes** (dataset/folder files spread across all NICs) | `8 MiB` default (`256 KiB`-aligned). Uses Kaggle API token (`~/.kaggle/kaggle.json`, env, or `providerConfig`). |
| `gdrive` | Google Drive API v3 (`uploadType=resumable`) | **No** (sequential per file + `308` resume/failover) | **Yes** (folder/batch files spread across all NICs) | `8 MiB` default (`256 KiB`-aligned). Google Drive v3 rejects out-of-order chunks on one session URI. |
| `gcs-resumable` | Google Cloud Storage JSON Resumable | **No** (sequential per file + `308` resume/failover) | **Yes** | `256 KiB`-aligned. Tip: use `provider: "s3"` with GCS HMAC keys if you need single-file parallel multipart! |
| `dropbox` | Dropbox API v2 (`upload_session`) | **No** (sequential per session) | **Yes** | `8 MiB` default (`<= 150 MiB` per chunk). |
| `onedrive` | Microsoft OneDrive / SharePoint Graph | **No** (sequential per session) | **Yes** | `10 MiB` default (`320 KiB`-aligned). |
| `github-release` | GitHub Release Assets | **No** (single stream per asset) | **Yes** (multiple assets in parallel) | Streams binary directly to `uploads.github.com`. |
| `single-stream` | Any monolithic `PUT` / `POST` / `multipart/form-data` endpoint | **No** | **Yes** (batch fan-out) | Use `probe_upload` first; `multiNicSupported` reports `false` for single files. |

---

## When to Use Each Mode

1. **Single huge file (e.g., 10 GB model weights, backup archive, dataset zip):**
   - Use **`s3`**, **`huggingface`**, **`azure-blob`**, **`tus`** (with `concatenation`), or **`chunked-put`** to combine all NICs' upload bandwidth into one file.
   - If uploading a single large file to **Kaggle** or **Google Drive**, Plexo still gives you automatic chunk-level `308` resume and NIC failover, or you can upload an **unpacked directory of files** so Plexo uploads multiple files simultaneously across all NICs.
2. **Dataset / folder / multi-asset upload (Kaggle datasets, Drive folders, GitHub release assets):**
   - Pass a directory path as `sourcePath`. Plexo automatically distributes individual files across all enabled NICs concurrently (`multi-file-batch`).
3. **Important Caveats:**
   - **Same-router warning:** Wi-Fi + Ethernet on the same router share one ISP uplink and do not increase speed. Pair independent uplinks (e.g., Fiber/Wi-Fi + 5G USB tether).
   - **IP-locked presigned URLs:** If a presigned URL or cookie is restricted to a single source IP (`403` on secondary NICs), Plexo marks that NIC failed or you can restrict `interfaceIds` to one NIC (or toggle it live via `set_transfer_network`).
