use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

const STARTER_FILES: [(&str, &str); 3] = [
    ("pipeline.yaml", include_str!("../quickstart/pipeline.yaml")),
    (
        "data/transactions.csv",
        include_str!("../quickstart/data/transactions.csv"),
    ),
    ("config.yaml", include_str!("../quickstart/config.yaml")),
];

pub(super) fn create_project(directory: &Path) -> io::Result<()> {
    fs::create_dir_all(directory)?;
    // The demo config changes checkpoint storage for every pipeline run here.
    if fs::read_dir(directory)?.next().transpose()?.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::DirectoryNotEmpty,
            "directory is not empty. Choose another directory with `streamling init <directory>`",
        ));
    }

    let data = directory.join("data");
    fs::create_dir(&data)?;
    let mut created = Vec::new();
    for (name, contents) in STARTER_FILES {
        let path = directory.join(name);
        // Keep the no-overwrite guarantee even if another writer races the check.
        let result = File::create_new(&path).and_then(|mut file| {
            created.push(path);
            file.write_all(contents.as_bytes())
        });
        if let Err(error) = result {
            for path in created {
                let _ = fs::remove_file(path);
            }
            let _ = fs::remove_dir(data);
            return Err(error);
        }
    }

    println!("Created pipeline.yaml, data/transactions.csv and config.yaml.");
    if directory == Path::new(".") {
        println!("Validate and run the pipeline here.\n");
    } else {
        println!(
            "Change to {} to validate and run the pipeline.\n",
            directory.display()
        );
    }
    println!("  streamling pipeline.yaml --validate");
    println!("  streamling pipeline.yaml\n");
    println!("Look for amounts 1500 and 2500. Edit the SQL in pipeline.yaml and run it again.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_creates_nested_directories_and_preserves_edits_on_retry() {
        let root = tempfile::tempdir().unwrap();
        let project = root.path().join("examples/my demo");
        create_project(&project).unwrap();
        for (name, expected) in STARTER_FILES {
            assert_eq!(fs::read_to_string(project.join(name)).unwrap(), expected);
        }
        let pipeline = project.join("pipeline.yaml");
        fs::write(&pipeline, "my edits").unwrap();
        assert_eq!(
            create_project(&project).unwrap_err().kind(),
            io::ErrorKind::DirectoryNotEmpty
        );
        assert_eq!(fs::read_to_string(pipeline).unwrap(), "my edits");
    }

    #[test]
    fn init_never_adds_demo_config_to_an_existing_project() {
        let project = tempfile::tempdir().unwrap();
        fs::write(project.path().join("production.yaml"), "existing").unwrap();
        assert!(create_project(project.path()).is_err());
        assert_eq!(fs::read_dir(project.path()).unwrap().count(), 1);
    }
}
