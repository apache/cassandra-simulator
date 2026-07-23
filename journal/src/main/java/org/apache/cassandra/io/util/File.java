package org.apache.cassandra.io.util;

import java.io.FilenameFilter;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

public class File
{
    private final Path path;

    public File(Path path) { this.path = path; }
    // nosemgrep: java.no-fqn -- java.io.File conflicts with this class
    public File(java.io.File file) { this(file.toPath()); }
    public File(File parent, String child) { this(parent.path.resolve(child)); }

    public Path toPath() { return path; }
    public String name() { return path.getFileName().toString(); }
    public File parent() { Path p = path.getParent(); return p == null ? null : new File(p); }
    public boolean exists() { return Files.exists(path); }
    public boolean createFileIfNotExists() throws IOException { if (exists()) return false; Files.createFile(path); return true; }
    public void delete() { try { Files.deleteIfExists(path); } catch (IOException e) { throw new RuntimeException(e); } }
    public void deleteIfExists() { delete(); }
    public void deleteOnExit() { path.toFile().deleteOnExit(); }
    public void deleteRecursiveOnExit() { path.toFile().deleteOnExit(); }
    public void move(File to) { try { Files.move(path, to.path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE); } catch (IOException e) { try { Files.move(path, to.path, StandardCopyOption.REPLACE_EXISTING); } catch (IOException e2) { throw new RuntimeException(e2); } } }
    public FileChannel newReadChannel() throws IOException { return FileChannel.open(path, StandardOpenOption.READ); }
    // nosemgrep: java.no-fqn -- java.io.File conflicts with this class
    public String[] listNames(FilenameFilter filter) throws IOException { java.io.File[] files = path.toFile().listFiles((dir, name) -> filter.accept(dir, name)); if (files == null) return new String[0]; String[] names = new String[files.length]; for (int i=0;i<files.length;i++) names[i] = files[i].getName(); return names; }
    public List<File> listUnchecked(Predicate<File> predicate) { try (DirectoryStream<Path> stream = Files.newDirectoryStream(path)) { List<File> out = new ArrayList<>(); for (Path p : stream) { File f = new File(p); if (predicate.test(f)) out.add(f); } return out; } catch (IOException e) { throw new RuntimeException(e); } }
    @Override public String toString() { return path.toString(); }
    @Override public boolean equals(Object o) { if (!(o instanceof File)) return false; File f = (File) o; return path.equals(f.path); }
    @Override public int hashCode() { return path.hashCode(); }
}
