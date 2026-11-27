package com.example.http_server

import android.content.Intent
import android.net.Uri
import android.os.Environment
import android.provider.DocumentsContract
import io.flutter.embedding.android.FlutterActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.MethodChannel
import java.io.File

class MainActivity : FlutterActivity() {
    companion object {
        private const val DEVICE_CHANNEL = "com.example.http_server/device"
        private const val DIRECTORY_PICKER_REQUEST_CODE = 1002
        private const val DOWNLOAD_PREFERENCES = "download_settings"
        private const val DOWNLOAD_DIRECTORY_KEY = "directory_path"
        private const val DOWNLOAD_DIRECTORY_URI_KEY = "directory_tree_uri"
    }

    private var pendingDirectoryPickerResult: MethodChannel.Result? = null

    override fun configureFlutterEngine(flutterEngine: FlutterEngine) {
        super.configureFlutterEngine(flutterEngine)
        MethodChannel(flutterEngine.dartExecutor.binaryMessenger, DEVICE_CHANNEL)
            .setMethodCallHandler { call, result ->
                when (call.method) {
                    "getBatteryInfo" -> {
                        HttpServerApplication.persistBatterySnapshot(this)
                        val snapshot = HttpServerApplication.readBatterySnapshot(this)
                        result.success(snapshot?.toMap())
                    }
                    "getFilesDir" -> {
                        result.success(filesDir.absolutePath)
                    }
                    "getMoviesDir" -> {
                        val moviesDir = getExternalFilesDir(Environment.DIRECTORY_MOVIES)
                        result.success(moviesDir?.absolutePath ?: (filesDir.absolutePath + "/Movies"))
                    }
                    "getDownloadDirectory" -> {
                        result.success(getDownloadDirectory())
                    }
                    "pickDownloadDirectory" -> {
                        pickDownloadDirectory(result)
                    }
                    else -> result.notImplemented()
                }
            }
    }

    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if (requestCode != DIRECTORY_PICKER_REQUEST_CODE) return

        val result = pendingDirectoryPickerResult ?: return
        pendingDirectoryPickerResult = null
        val uri = data?.data
        if (resultCode != RESULT_OK || uri == null) {
            result.success(null)
            return
        }

        try {
            val path = localDirectoryPath(uri)
                ?: throw IllegalArgumentException(
                    "Choose a folder stored on this device."
                )
            val accessFlags = data.flags and (
                Intent.FLAG_GRANT_READ_URI_PERMISSION or
                    Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                )
            if ((accessFlags and Intent.FLAG_GRANT_WRITE_URI_PERMISSION) == 0) {
                throw IllegalArgumentException(
                    "Android did not grant write access to the selected folder."
                )
            }
            contentResolver.takePersistableUriPermission(uri, accessFlags)
            val preferences = getSharedPreferences(DOWNLOAD_PREFERENCES, MODE_PRIVATE)
            val previousUri = preferences.getString(DOWNLOAD_DIRECTORY_URI_KEY, null)
            val saved = preferences
                .edit()
                .putString(DOWNLOAD_DIRECTORY_KEY, path)
                .putString(DOWNLOAD_DIRECTORY_URI_KEY, uri.toString())
                .commit()
            if (!saved) {
                throw IllegalStateException("Could not save the selected folder.")
            }
            if (previousUri != null && previousUri != uri.toString()) {
                try {
                    contentResolver.releasePersistableUriPermission(
                        Uri.parse(previousUri),
                        Intent.FLAG_GRANT_READ_URI_PERMISSION or
                            Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                    )
                } catch (_: SecurityException) {
                }
            }
            result.success(path)
        } catch (error: Exception) {
            result.error(
                "download_directory_error",
                error.message ?: "Could not use the selected folder.",
                null
            )
        }
    }

    private fun pickDownloadDirectory(result: MethodChannel.Result) {
        if (pendingDirectoryPickerResult != null) {
            result.error("picker_in_progress", "Folder selection is already open.", null)
            return
        }

        pendingDirectoryPickerResult = result
        try {
            startActivityForResult(
                Intent(Intent.ACTION_OPEN_DOCUMENT_TREE),
                DIRECTORY_PICKER_REQUEST_CODE
            )
        } catch (error: Exception) {
            pendingDirectoryPickerResult = null
            result.error(
                "folder_picker_failed",
                error.message ?: "Could not open the folder picker.",
                null
            )
        }
    }

    private fun getDownloadDirectory(): String {
        val preferences = getSharedPreferences(DOWNLOAD_PREFERENCES, MODE_PRIVATE)
        val selectedUri = preferences.getString(DOWNLOAD_DIRECTORY_URI_KEY, null)
        val selectedPath = preferences.getString(DOWNLOAD_DIRECTORY_KEY, null)
        return if (selectedUri != null && selectedPath != null) {
            selectedPath
        } else {
            val moviesDir = getExternalFilesDir(Environment.DIRECTORY_MOVIES)
            moviesDir?.absolutePath ?: File(filesDir, "Movies").absolutePath
        }
    }

    private fun localDirectoryPath(uri: Uri): String? {
        if (uri.authority != "com.android.externalstorage.documents") return null

        val documentId = DocumentsContract.getTreeDocumentId(uri)
        val separator = documentId.indexOf(':')
        if (separator <= 0) return null

        val volumeId = documentId.substring(0, separator)
        val relativePath = Uri.decode(documentId.substring(separator + 1))
        if (relativePath.split('/').any { it == ".." }) return null

        val root = if (volumeId.equals("primary", ignoreCase = true)) {
            Environment.getExternalStorageDirectory()
        } else {
            val marker = "${File.separator}Android${File.separator}data${File.separator}"
            getExternalFilesDirs(null)
                .filterNotNull()
                .mapNotNull { directory ->
                    val directoryPath = directory.absolutePath
                    val markerIndex = directoryPath.indexOf(marker)
                    if (markerIndex <= 0) null
                    else File(directoryPath.substring(0, markerIndex))
                }
                .firstOrNull { it.name.equals(volumeId, ignoreCase = true) }
                ?: return null
        }.canonicalFile

        val selected = File(root, relativePath).canonicalFile
        if (selected.path != root.path &&
            !selected.path.startsWith(root.path + File.separator)
        ) {
            return null
        }
        return selected.absolutePath
    }
}
