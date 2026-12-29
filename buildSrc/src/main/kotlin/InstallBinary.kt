import java.io.File
import java.net.URI
import java.security.MessageDigest
import javax.inject.Inject
import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.Internal
import org.gradle.api.tasks.TaskAction
import org.gradle.process.ExecOperations

/** Verifies a third-party archive, downloading it if missing, and unpacks it to runtime/bin. */
abstract class InstallBinary @Inject constructor(private val exec: ExecOperations) : DefaultTask() {
    @get:Input abstract val url: Property<String>
    @get:Input abstract val sha256: Property<String>
    /** Directory at the root of the archive. */
    @get:Input abstract val folder: Property<String>
    @get:Internal abstract val rootDir: Property<File>

    @TaskAction
    fun install() {
        val root = rootDir.get()
        val bin = File(root, "runtime/bin").apply { mkdirs() }
        val target = File(bin, folder.get())
        val marker = File(target, ".installed-${sha256.get()}")
        if (marker.exists()) return

        val fileName = url.get().substringAfterLast('/')
        val archive = File(root, "components/$fileName")
        if (!archive.exists()) download(archive)
        val actual = hash(archive)
        if (actual != sha256.get()) {
            throw GradleException("Checksum mismatch for $archive\n  expected ${sha256.get()}\n  actual   $actual")
        }

        target.deleteRecursively()
        // Windows' own tar reads both .zip and .tar.gz, and is far faster than Gradle's copy.
        exec.exec {
            commandLine("${System.getenv("SystemRoot")}\\System32\\tar.exe", "-xf", archive.path, "-C", bin.path)
        }
        marker.createNewFile()
        logger.lifecycle("Installed ${folder.get()}")
    }

    private fun download(to: File) {
        logger.lifecycle("Downloading ${url.get()}")
        to.parentFile.mkdirs()
        val part = File(to.path + ".part")
        URI(url.get()).toURL().openStream().use { input -> part.outputStream().use { input.copyTo(it) } }
        if (!part.renameTo(to)) throw GradleException("Could not rename $part")
    }

    private fun hash(file: File): String {
        val digest = MessageDigest.getInstance("SHA-256")
        file.inputStream().use { input ->
            val buffer = ByteArray(1 shl 20)
            while (true) {
                val n = input.read(buffer)
                if (n < 0) break
                digest.update(buffer, 0, n)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }
}
