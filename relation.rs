//! Fixed-schema relational storage backed by slotted 16 KiB pages.
//!
//! See `specs/02-relation.txt` for the persistent layout. A relation must not
//! be opened for writing more than once at a time.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const PAGE_SIZE: usize = 16 * 1024;
pub const LAYOUT_VERSION: u16 = 1;
const METADATA_SIZE: usize = 16;
const HEADER_SIZE: usize = 32;
const POINTER_SIZE: usize = 4;
const TUPLE_SIZE: usize = 8;
const LIVE: u32 = 1;
const FIELD_MASK: u32 = 0x7fff;

/// The fixed schema currently supported by relation files.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Tuple {
    pub id: i32,
    pub value: i32,
}

/// A stable location within a relation. Page zero is the metadata page.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordId {
    pub page_index: u64,
    pub record_index: u16,
}

/// Metadata stored at the beginning of page zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetadataPage {
    pub first_data_page_offset: u64,
    pub page_count: u64,
}

/// The fixed-size header at the beginning of a data page.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageHeader {
    pub layout_version: u16,
    pub lower: u16,
    pub upper: u16,
    pub reserved: [u8; 26],
}

/// The catalog directory containing the relation data files.
pub struct RelationEngine {
    path: PathBuf,
}

impl RelationEngine {
    pub fn try_new(path: &Path) -> io::Result<Self> {
        fs::create_dir_all(path)?;
        Ok(Self {
            path: path.to_path_buf(),
        })
    }

    fn relation_path(&self, name: &str) -> io::Result<PathBuf> {
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid relation name",
            ));
        }
        Ok(self.path.join(format!("{name}.rel")))
    }

    /// Create a new, empty relation. Existing relations are not overwritten.
    pub fn create_relation(&self, name: &str) -> io::Result<Relation> {
        let path = self.relation_path(name)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        let metadata = MetadataPage {
            first_data_page_offset: PAGE_SIZE as u64,
            page_count: 1,
        };
        let mut page = [0; PAGE_SIZE];
        page[..8].copy_from_slice(&metadata.first_data_page_offset.to_le_bytes());
        page[8..METADATA_SIZE].copy_from_slice(&metadata.page_count.to_le_bytes());
        file.write_all(&page)?;
        Ok(Relation { file, metadata })
    }

    /// Open an existing relation, checking its metadata and file length.
    pub fn open_relation(&self, name: &str) -> io::Result<Relation> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.relation_path(name)?)?;
        let mut bytes = [0; METADATA_SIZE];
        file.read_exact(&mut bytes)?;
        let metadata = MetadataPage {
            first_data_page_offset: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
            page_count: u64::from_le_bytes(bytes[8..].try_into().unwrap()),
        };
        if metadata.first_data_page_offset != PAGE_SIZE as u64
            || metadata.page_count == 0
            || metadata.page_count.checked_mul(PAGE_SIZE as u64) != Some(file.metadata()?.len())
        {
            return Err(invalid_data("invalid relation metadata or file length"));
        }
        Ok(Relation { file, metadata })
    }
}

/// An open relation. Operations write directly to its file.
pub struct Relation {
    file: File,
    metadata: MetadataPage,
}

impl Relation {
    pub fn metadata(&self) -> MetadataPage {
        self.metadata
    }

    /// Append a tuple and return its stable record ID.
    pub fn insert(&mut self, tuple: Tuple) -> io::Result<RecordId> {
        let last = self.metadata.page_count - 1;
        let (page_index, mut page, mut header, new_page) = if last == 0 {
            (1, [0; PAGE_SIZE], empty_header(), true)
        } else {
            let (page, header) = self.read_page(last)?;
            if usize::from(header.lower) + POINTER_SIZE + TUPLE_SIZE <= usize::from(header.upper) {
                (last, page, header, false)
            } else {
                (
                    self.metadata.page_count,
                    [0; PAGE_SIZE],
                    empty_header(),
                    true,
                )
            }
        };

        let record_index = (usize::from(header.lower) - HEADER_SIZE) / POINTER_SIZE;
        let offset = usize::from(header.upper) - TUPLE_SIZE;
        page[offset..offset + 4].copy_from_slice(&tuple.id.to_le_bytes());
        page[offset + 4..offset + TUPLE_SIZE].copy_from_slice(&tuple.value.to_le_bytes());
        let pointer = ((offset as u32) << 17) | (LIVE << 15) | TUPLE_SIZE as u32;
        let pointer_offset = usize::from(header.lower);
        page[pointer_offset..pointer_offset + POINTER_SIZE].copy_from_slice(&pointer.to_le_bytes());
        header.lower += POINTER_SIZE as u16;
        header.upper = offset as u16;
        page[..2].copy_from_slice(&header.layout_version.to_le_bytes());
        page[2..4].copy_from_slice(&header.lower.to_le_bytes());
        page[4..6].copy_from_slice(&header.upper.to_le_bytes());
        page[6..HEADER_SIZE].copy_from_slice(&header.reserved);
        self.write_page(page_index, &page)?;
        if new_page {
            let page_count = self
                .metadata
                .page_count
                .checked_add(1)
                .ok_or_else(|| invalid_data("page count overflow"))?;
            self.file.seek(SeekFrom::Start(8))?;
            self.file.write_all(&page_count.to_le_bytes())?;
            self.metadata.page_count = page_count;
        }
        Ok(RecordId {
            page_index,
            record_index: record_index as u16,
        })
    }

    /// Read a record by ID, returning `None` if the ID does not exist.
    pub fn get(&mut self, id: RecordId) -> io::Result<Option<Tuple>> {
        if id.page_index == 0 || id.page_index >= self.metadata.page_count {
            return Ok(None);
        }
        let (page, header) = self.read_page(id.page_index)?;
        let count = (usize::from(header.lower) - HEADER_SIZE) / POINTER_SIZE;
        if usize::from(id.record_index) >= count {
            return Ok(None);
        }
        let pointer_offset = HEADER_SIZE + usize::from(id.record_index) * POINTER_SIZE;
        let pointer =
            u32::from_le_bytes(page[pointer_offset..pointer_offset + 4].try_into().unwrap());
        let offset = (pointer >> 17) as usize;
        Ok(Some(Tuple {
            id: i32::from_le_bytes(page[offset..offset + 4].try_into().unwrap()),
            value: i32::from_le_bytes(page[offset + 4..offset + TUPLE_SIZE].try_into().unwrap()),
        }))
    }

    fn read_page(&mut self, index: u64) -> io::Result<([u8; PAGE_SIZE], PageHeader)> {
        let offset = index
            .checked_mul(PAGE_SIZE as u64)
            .ok_or_else(|| invalid_data("page offset overflow"))?;
        self.file.seek(SeekFrom::Start(offset))?;
        let mut page = [0; PAGE_SIZE];
        self.file.read_exact(&mut page)?;
        let header = PageHeader {
            layout_version: u16::from_le_bytes(page[..2].try_into().unwrap()),
            lower: u16::from_le_bytes(page[2..4].try_into().unwrap()),
            upper: u16::from_le_bytes(page[4..6].try_into().unwrap()),
            reserved: page[6..HEADER_SIZE].try_into().unwrap(),
        };
        let lower = usize::from(header.lower);
        let upper = usize::from(header.upper);
        if header.layout_version != LAYOUT_VERSION
            || !(HEADER_SIZE..=PAGE_SIZE).contains(&lower)
            || (lower - HEADER_SIZE) % POINTER_SIZE != 0
            || upper > PAGE_SIZE
            || lower > upper
        {
            return Err(invalid_data("invalid data page header"));
        }
        let count = (lower - HEADER_SIZE) / POINTER_SIZE;
        if count * TUPLE_SIZE > PAGE_SIZE || upper != PAGE_SIZE - count * TUPLE_SIZE {
            return Err(invalid_data("invalid data page header"));
        }
        for i in 0..count {
            let start = HEADER_SIZE + i * POINTER_SIZE;
            let pointer = u32::from_le_bytes(page[start..start + 4].try_into().unwrap());
            let offset = (pointer >> 17) as usize;
            let status = (pointer >> 15) & 3;
            let size = pointer & FIELD_MASK;
            if offset != PAGE_SIZE - (i + 1) * TUPLE_SIZE
                || status != LIVE
                || size != TUPLE_SIZE as u32
            {
                return Err(invalid_data("invalid record pointer"));
            }
        }
        Ok((page, header))
    }

    fn write_page(&mut self, index: u64, page: &[u8; PAGE_SIZE]) -> io::Result<()> {
        let offset = index
            .checked_mul(PAGE_SIZE as u64)
            .ok_or_else(|| invalid_data("page offset overflow"))?;
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(page)
    }
}

fn empty_header() -> PageHeader {
    PageHeader {
        layout_version: LAYOUT_VERSION,
        lower: HEADER_SIZE as u16,
        upper: PAGE_SIZE as u16,
        reserved: [0; 26],
    }
}

fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn creates_independent_relations_and_reopens_records() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(&root.path().join("catalog"))?;
        let mut people = engine.create_relation("people")?;
        let mut other = engine.create_relation("other")?;
        assert_eq!(people.metadata().page_count, 1);
        assert_eq!(people.file.metadata()?.len(), PAGE_SIZE as u64);

        let first = Tuple { id: 1, value: -7 };
        let second = Tuple {
            id: i32::MIN,
            value: i32::MAX,
        };
        let first_id = people.insert(first)?;
        let second_id = people.insert(second)?;
        assert_eq!(
            first_id,
            RecordId {
                page_index: 1,
                record_index: 0
            }
        );
        assert_eq!(
            second_id,
            RecordId {
                page_index: 1,
                record_index: 1
            }
        );
        assert_eq!(other.insert(second)?, first_id);
        assert_eq!(people.get(first_id)?, Some(first));
        assert_eq!(other.get(first_id)?, Some(second));
        assert_eq!(
            people.get(RecordId {
                page_index: 0,
                record_index: 0
            })?,
            None
        );
        assert_eq!(
            people.get(RecordId {
                page_index: 1,
                record_index: 2
            })?,
            None
        );
        assert_eq!(
            people.get(RecordId {
                page_index: 2,
                record_index: 0
            })?,
            None
        );
        drop(people);

        let mut reopened = engine.open_relation("people")?;
        assert_eq!(
            reopened.metadata(),
            MetadataPage {
                first_data_page_offset: PAGE_SIZE as u64,
                page_count: 2,
            }
        );
        assert_eq!(reopened.get(first_id)?, Some(first));
        assert_eq!(reopened.get(second_id)?, Some(second));
        assert_eq!(
            reopened.insert(first)?,
            RecordId {
                page_index: 1,
                record_index: 2
            }
        );
        Ok(())
    }

    #[test]
    fn serializes_header_pointers_and_reverse_order_records() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(root.path())?;
        let mut relation = engine.create_relation("layout")?;
        for id in 1..=3 {
            relation.insert(Tuple { id, value: id * 10 })?;
        }
        drop(relation);
        let bytes = fs::read(root.path().join("layout.rel"))?;
        assert_eq!(bytes.len(), PAGE_SIZE * 2);
        assert_eq!(&bytes[0..8], &(PAGE_SIZE as u64).to_le_bytes());
        assert_eq!(&bytes[8..16], &2u64.to_le_bytes());
        assert!(bytes[16..PAGE_SIZE].iter().all(|&b| b == 0));
        let page = &bytes[PAGE_SIZE..];
        assert_eq!(std::mem::size_of::<PageHeader>(), 32);
        assert_eq!(&page[..6], &[1, 0, 44, 0, 0xe8, 0x3f]);
        assert!(page[6..32].iter().all(|&b| b == 0));
        for i in 0..3 {
            let start = 32 + i * 4;
            let pointer = u32::from_le_bytes(page[start..start + 4].try_into().unwrap());
            assert_eq!(pointer >> 17, (PAGE_SIZE - (i + 1) * 8) as u32);
            assert_eq!((pointer >> 15) & 3, 1);
            assert_eq!(pointer & 0x7fff, 8);
            let offset = PAGE_SIZE - (i + 1) * 8;
            assert_eq!(&page[offset..offset + 4], &((i + 1) as i32).to_le_bytes());
            assert_eq!(
                &page[offset + 4..offset + 8],
                &(((i + 1) * 10) as i32).to_le_bytes()
            );
        }
        Ok(())
    }

    #[test]
    fn allocates_another_page_at_capacity_and_preserves_ids() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(root.path())?;
        let mut relation = engine.create_relation("full")?;
        let capacity = (PAGE_SIZE - HEADER_SIZE) / (POINTER_SIZE + TUPLE_SIZE);
        assert_eq!(capacity, 1362);
        for i in 0..capacity {
            let id = relation.insert(Tuple {
                id: i as i32,
                value: -(i as i32),
            })?;
            assert_eq!(
                id,
                RecordId {
                    page_index: 1,
                    record_index: i as u16
                }
            );
        }
        let next = relation.insert(Tuple { id: 99, value: 100 })?;
        assert_eq!(
            next,
            RecordId {
                page_index: 2,
                record_index: 0
            }
        );
        assert_eq!(relation.metadata().page_count, 3);
        drop(relation);
        let mut relation = engine.open_relation("full")?;
        assert_eq!(relation.file.metadata()?.len(), (PAGE_SIZE * 3) as u64);
        assert_eq!(
            relation.get(RecordId {
                page_index: 1,
                record_index: (capacity - 1) as u16
            })?,
            Some(Tuple {
                id: (capacity - 1) as i32,
                value: -((capacity - 1) as i32)
            })
        );
        assert_eq!(relation.get(next)?, Some(Tuple { id: 99, value: 100 }));
        Ok(())
    }

    #[test]
    fn rejects_invalid_names_duplicates_and_bad_files() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(root.path())?;
        assert_eq!(
            engine.create_relation("../escape").err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            engine.open_relation("").err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        let mut relation = engine.create_relation("bad")?;
        assert_eq!(
            engine.create_relation("bad").err().unwrap().kind(),
            io::ErrorKind::AlreadyExists
        );
        let id = relation.insert(Tuple { id: 1, value: 2 })?;
        drop(relation);
        let path = root.path().join("bad.rel");
        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(PAGE_SIZE as u64 + HEADER_SIZE as u64))?;
        file.write_all(&0u32.to_le_bytes())?;
        drop(file);
        let mut relation = engine.open_relation("bad")?;
        assert_eq!(
            relation.get(id).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            relation
                .insert(Tuple { id: 3, value: 4 })
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        drop(relation);

        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(8))?;
        file.write_all(&3u64.to_le_bytes())?;
        drop(file);
        assert_eq!(
            engine.open_relation("bad").err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_metadata_and_page_header() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(root.path())?;
        let mut relation = engine.create_relation("corrupt")?;
        let id = relation.insert(Tuple { id: 1, value: 2 })?;
        drop(relation);
        let path = root.path().join("corrupt.rel");
        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.write_all(&0u64.to_le_bytes())?;
        drop(file);
        assert_eq!(
            engine.open_relation("corrupt").err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );

        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.write_all(&(PAGE_SIZE as u64).to_le_bytes())?;
        file.seek(SeekFrom::Start(PAGE_SIZE as u64))?;
        file.write_all(&u16::MAX.to_le_bytes())?;
        drop(file);
        let mut relation = engine.open_relation("corrupt")?;
        assert_eq!(
            relation.get(id).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        Ok(())
    }

    #[test]
    fn validates_version_and_free_space_bounds() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(root.path())?;
        let mut relation = engine.create_relation("bounds")?;
        let id = relation.insert(Tuple { id: 1, value: 2 })?;
        drop(relation);
        let path = root.path().join("bounds.rel");
        let original = fs::read(&path)?;
        for (field, value) in [
            (0, 0u16),
            (0, LAYOUT_VERSION + 1),
            (2, 31),
            (2, 33),
            (2, (PAGE_SIZE + 1) as u16),
            (4, (PAGE_SIZE + 1) as u16),
            (4, 35),
            (4, PAGE_SIZE as u16),
        ] {
            let mut bytes = original.clone();
            bytes[PAGE_SIZE + field..PAGE_SIZE + field + 2].copy_from_slice(&value.to_le_bytes());
            fs::write(&path, bytes)?;
            let mut relation = engine.open_relation("bounds")?;
            assert_eq!(
                relation.get(id).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert_eq!(
                relation
                    .insert(Tuple { id: 3, value: 4 })
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        Ok(())
    }

    #[test]
    fn preserves_reserved_header_bytes_on_insert() -> io::Result<()> {
        let root = tempdir()?;
        let engine = RelationEngine::try_new(root.path())?;
        let mut relation = engine.create_relation("reserved")?;
        relation.insert(Tuple { id: 1, value: 2 })?;
        drop(relation);
        let path = root.path().join("reserved.rel");
        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(PAGE_SIZE as u64 + 6))?;
        file.write_all(&[0x5a; 26])?;
        drop(file);
        let mut relation = engine.open_relation("reserved")?;
        relation.insert(Tuple { id: 3, value: 4 })?;
        drop(relation);
        let bytes = fs::read(path)?;
        assert_eq!(&bytes[PAGE_SIZE + 6..PAGE_SIZE + 32], &[0x5a; 26]);
        Ok(())
    }
}
