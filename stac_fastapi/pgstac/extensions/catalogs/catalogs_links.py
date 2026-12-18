"""Link helpers for catalogs."""

from typing import Any
from urllib.parse import urljoin

import attr
from stac_pydantic.links import Relations
from stac_pydantic.shared import MimeTypes

from stac_fastapi.pgstac.models.links import INFERRED_LINK_RELS, BaseLinks

# Rels that catalog-scoped responses generate from `parent_ids` (the poly-hierarchy),
# see the Link Relations section of https://github.com/StacLabs/multi-tenant-catalogs
STRUCTURAL_LINK_RELS = ("related", "canonical", "duplicate")


def merge_stored_links(
    generated_links: list[dict[str, Any]],
    stored_links: list[dict[str, Any]] | None,
    base_url: str,
) -> list[dict[str, Any]]:
    """Return the generated links of a catalog-scoped response, then the stored ones.

    Used by every catalog-scoped route, so stored links get the same treatment
    everywhere. Relative hrefs are resolved against the base URL. A stored link
    is dropped when:

    - its rel is one the server infers (self, parent, root, items...);
    - its rel is queryables and a queryables link was generated: a collection
      gets one, a catalog has none generated and keeps its stored one;
    - its rel is structural (`related`, `canonical`, `duplicate`) and it points
      into this API's `/catalogs/` tree, or its rel is `duplicate`: those are
      generated from `parent_ids`, so a stored one can only be a copy of an
      earlier response, possibly stale, and would also bypass
      `catalogs_hide_alternate_parents`. A stored `related` or `canonical` link
      to another site is kept;
    - a link with the same rel and href was generated.
    """
    base = base_url.rstrip("/")
    generated = {(link.get("rel"), link.get("href")) for link in generated_links}
    dropped_rels = {*INFERRED_LINK_RELS, "duplicate"}
    if any(link.get("rel") == Relations.queryables.value for link in generated_links):
        dropped_rels.add(Relations.queryables.value)
    kept = []
    for link in stored_links or []:
        if not isinstance(link, dict) or not link.get("href"):
            continue
        rel = link.get("rel")
        if rel in dropped_rels:
            continue
        href = urljoin(f"{base}/", str(link["href"]))
        if rel in STRUCTURAL_LINK_RELS and href.startswith(f"{base}/catalogs/"):
            continue
        if (rel, href) in generated:
            continue
        kept.append({**link, "href": href})
    return [*generated_links, *kept]


@attr.s
class CatalogLinks(BaseLinks):
    """Create inferred links specific to catalogs.

    Generates self, parent, and child links for a catalog based on its
    position in the hierarchy, its child catalogs and its linked collections.

    Attributes:
        catalog_id: The ID of the catalog.
        parent_ids: List of parent catalog IDs (empty for root).
        child_catalog_ids: List of child catalog IDs.
        child_collection_ids: List of the IDs of the collections linked to the catalog.
    """

    catalog_id: str = attr.ib()
    parent_ids: list[str] = attr.ib(kw_only=True, factory=list)
    child_catalog_ids: list[str] = attr.ib(kw_only=True, factory=list)
    child_collection_ids: list[str] = attr.ib(kw_only=True, factory=list)

    def link_self(self) -> dict:
        """Return the self link.

        Returns:
            A link dict with rel='self' pointing to this catalog.
        """
        return {
            "rel": Relations.self.value,
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}"),
        }

    def link_parent(self) -> dict | None:
        """Create the `parent` link.

        For nested catalogs, points to the first parent catalog.
        For root catalogs, points to the root catalog.

        Returns:
            A link dict with rel='parent', or None if no parent.
        """
        if self.parent_ids:
            # Nested catalog: parent link to first parent
            return {
                "rel": Relations.parent.value,
                "type": MimeTypes.json.value,
                "href": self.resolve(f"catalogs/{self.parent_ids[0]}"),
                "title": self.parent_ids[0],
            }
        else:
            # Top-level catalog: parent link to root
            return {
                "rel": Relations.parent.value,
                "type": MimeTypes.json.value,
                "href": self.base_url,
                "title": "Root Catalog",
            }

    def link_child(self) -> list[dict] | None:
        """Create `child` links for sub-catalogs and linked collections.

        Returns:
            A list of link dicts with rel='child' for each child catalog
            (`/catalogs/{subId}`) and each linked collection
            (`/catalogs/{catalogId}/collections/{collectionId}`), or None if no
            children.
        """
        hrefs = [f"catalogs/{child_id}" for child_id in self.child_catalog_ids] + [
            f"catalogs/{self.catalog_id}/collections/{collection_id}"
            for collection_id in self.child_collection_ids
        ]
        if not hrefs:
            return None

        return [
            {
                "rel": "child",
                "type": MimeTypes.json.value,
                "href": self.resolve(href),
            }
            for href in hrefs
        ]

    def link_root(self) -> dict:
        """Return the root catalog link.

        Returns:
            A link dict with rel='root' pointing to the global root.
        """
        return {
            "rel": Relations.root.value,
            "type": MimeTypes.json.value,
            "href": self.base_url,
        }

    def link_data(self) -> dict:
        """Return the data link to collections endpoint.

        Returns:
            A link dict with rel='data' pointing to the collections endpoint.
        """
        return {
            "rel": "data",
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}/collections"),
        }

    def link_catalogs(self) -> dict:
        """Return the catalogs link to sub-catalogs endpoint.

        Returns:
            A link dict pointing to the sub-catalogs endpoint.
        """
        return {
            "rel": "catalogs",
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}/catalogs"),
        }

    def link_children(self) -> dict:
        """Return the children link to children endpoint.

        Returns:
            A link dict pointing to the children endpoint.
        """
        return {
            "rel": "children",
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}/children"),
        }


@attr.s
class ChildLinks(BaseLinks):
    """Create inferred links for a child (catalog or collection) in a scoped context.

    Generates self, parent, and root links for a child accessed through
    a parent catalog's children endpoint.

    Attributes:
        catalog_id: The ID of the parent catalog.
        child_id: The ID of the child (catalog or collection).
        child_type: The type of the child ('Catalog' or 'Collection').
        parent_ids: List of parent catalog IDs (for poly-hierarchy).
    """

    catalog_id: str = attr.ib()
    child_id: str = attr.ib()
    child_type: str = attr.ib()
    parent_ids: list[str] = attr.ib(kw_only=True, factory=list)

    def link_self(self) -> dict:
        """Return the self link pointing to this child in scoped context.

        Returns:
            A link dict with rel='self' pointing to the scoped child.
        """
        if self.child_type == "Catalog":
            href = self.resolve(f"catalogs/{self.catalog_id}/catalogs/{self.child_id}")
        else:  # Collection
            href = self.resolve(f"catalogs/{self.catalog_id}/collections/{self.child_id}")

        return {
            "rel": Relations.self.value,
            "type": MimeTypes.json.value,
            "href": href,
        }

    def link_parent(self) -> dict:
        """Create the `parent` link pointing to the parent catalog.

        Returns:
            A link dict with rel='parent' pointing to the parent catalog.
        """
        return {
            "rel": Relations.parent.value,
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}"),
        }

    def link_root(self) -> dict:
        """Return the root catalog link.

        Returns:
            A link dict with rel='root' pointing to the global root.
        """
        return {
            "rel": Relations.root.value,
            "type": MimeTypes.json.value,
            "href": self.base_url,
        }

    def link_queryables(self) -> dict | None:
        """Return the queryables link of a child collection.

        Returns:
            A link dict pointing to /collections/{collectionId}/queryables, as
            the scoped collection endpoint gives it, or None for a catalog.
        """
        if self.child_type == "Catalog":
            return None
        return {
            "rel": Relations.queryables.value,
            "type": MimeTypes.jsonschema.value,
            "title": "Queryables",
            "href": self.resolve(f"collections/{self.child_id}/queryables"),
        }

    def link_related(self) -> list[dict] | None:
        """Create related links for alternative parents (poly-hierarchy).

        Returns:
            A list of link dicts with rel='related' for other parents, or None.
        """
        if not self.parent_ids or len(self.parent_ids) <= 1:
            return None

        # Check if hide_alternate_parents is enabled
        hide_alternate_parents = getattr(
            self.request.app.state, "catalogs_hide_alternate_parents", False
        )
        if hide_alternate_parents:
            return None

        related_links = []
        for parent_id in self.parent_ids:
            if parent_id != self.catalog_id:  # Don't link to self
                if self.child_type == "Catalog":
                    href = self.resolve(f"catalogs/{parent_id}/catalogs/{self.child_id}")
                else:  # Collection
                    href = self.resolve(
                        f"catalogs/{parent_id}/collections/{self.child_id}"
                    )

                related_links.append(
                    {
                        "rel": "related",
                        "type": MimeTypes.json.value,
                        "href": href,
                    }
                )
        return related_links if related_links else None


@attr.s
class SubCatalogLinks(BaseLinks):
    """Create inferred links for a single sub-catalog in a scoped context.

    Generates self, parent, and root links for a sub-catalog accessed through
    a parent catalog endpoint.

    Attributes:
        catalog_id: The ID of the parent catalog.
        sub_catalog_id: The ID of the sub-catalog.
        parent_ids: List of parent catalog IDs (for poly-hierarchy).
    """

    catalog_id: str = attr.ib()
    sub_catalog_id: str = attr.ib()
    parent_ids: list[str] = attr.ib(kw_only=True, factory=list)

    def link_self(self) -> dict:
        """Return the self link pointing to this sub-catalog in scoped context.

        Returns:
            A link dict with rel='self' pointing to the scoped sub-catalog.
        """
        return {
            "rel": Relations.self.value,
            "type": MimeTypes.json.value,
            "href": self.resolve(
                f"catalogs/{self.catalog_id}/catalogs/{self.sub_catalog_id}"
            ),
        }

    def link_parent(self) -> dict:
        """Create the `parent` link pointing to the parent catalog.

        Returns:
            A link dict with rel='parent' pointing to the parent catalog.
        """
        return {
            "rel": Relations.parent.value,
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}"),
        }

    def link_root(self) -> dict:
        """Return the root catalog link.

        Returns:
            A link dict with rel='root' pointing to the global root.
        """
        return {
            "rel": Relations.root.value,
            "type": MimeTypes.json.value,
            "href": self.base_url,
        }

    def link_related(self) -> list[dict] | None:
        """Create related links for alternative parents (poly-hierarchy).

        Returns:
            A list of link dicts with rel='related' for other parents, or None.
        """
        if not self.parent_ids or len(self.parent_ids) <= 1:
            return None

        # Check if hide_alternate_parents is enabled
        hide_alternate_parents = getattr(
            self.request.app.state, "catalogs_hide_alternate_parents", False
        )
        if hide_alternate_parents:
            return None

        related_links = []
        for parent_id in self.parent_ids:
            if parent_id != self.catalog_id:  # Don't link to self
                related_links.append(
                    {
                        "rel": "related",
                        "type": MimeTypes.json.value,
                        "href": self.resolve(
                            f"catalogs/{parent_id}/catalogs/{self.sub_catalog_id}"
                        ),
                    }
                )
        return related_links if related_links else None


@attr.s
class CatalogSubcatalogsLinks(BaseLinks):
    """Create inferred links for sub-catalogs listing.

    Generates self, parent, and next links for a paginated list of sub-catalogs.

    Attributes:
        catalog_id: The ID of the parent catalog.
        next_token: Pagination token for the next page (if any).
        limit: The number of results per page.
    """

    catalog_id: str = attr.ib()
    next_token: str | None = attr.ib(kw_only=True, default=None)
    limit: int = attr.ib(kw_only=True, default=10)

    def link_self(self) -> dict:
        """Return the self link.

        Returns:
            A link dict with rel='self' pointing to the sub-catalogs listing.
        """
        return {
            "rel": Relations.self.value,
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}/catalogs"),
            "title": "Sub-catalogs",
        }

    def link_parent(self) -> dict:
        """Create the `parent` link.

        Returns:
            A link dict with rel='parent' pointing to the parent catalog.
        """
        return {
            "rel": Relations.parent.value,
            "type": MimeTypes.json.value,
            "href": self.resolve(f"catalogs/{self.catalog_id}"),
            "title": "Parent Catalog",
        }

    def link_next(self) -> dict | None:
        """Create link for next page.

        Returns:
            A link dict with rel='next' for pagination, or None if no next page.
        """
        if self.next_token is not None:
            return {
                "rel": Relations.next.value,
                "type": MimeTypes.json.value,
                "href": self.resolve(
                    f"catalogs/{self.catalog_id}/catalogs?limit={self.limit}&token={self.next_token}"
                ),
            }
        return None


@attr.s
class ScopedCollectionLinks(BaseLinks):
    """Create inferred links for a collection in a scoped catalog context.

    Generates related, duplicate, and canonical links for a collection accessed
    through a specific catalog endpoint (/catalogs/{catalogId}/collections/{collectionId}).

    Attributes:
        collection_id: The ID of the collection.
        catalog_id: The ID of the parent catalog (current context).
        parent_ids: List of parent catalog IDs (for poly-hierarchy).
    """

    collection_id: str = attr.ib()
    catalog_id: str = attr.ib()
    parent_ids: list[str] = attr.ib(kw_only=True, factory=list)

    def link_related(self) -> list[dict] | None:
        """Create related links for alternative parent catalogs (poly-hierarchy).

        Returns:
            A list of link dicts with rel='related' for other parent catalogs, or None.
        """
        if not self.parent_ids or len(self.parent_ids) <= 1:
            return None

        # Check if hide_alternate_parents is enabled
        hide_alternate_parents = getattr(
            self.request.app.state, "catalogs_hide_alternate_parents", False
        )
        if hide_alternate_parents:
            return None

        related_links = []
        for parent_id in self.parent_ids:
            if parent_id != self.catalog_id:  # Don't link to self
                related_links.append(
                    {
                        "rel": "related",
                        "type": MimeTypes.json.value,
                        "href": self.resolve(f"catalogs/{parent_id}"),
                        "title": parent_id,
                    }
                )
        return related_links if related_links else None

    def link_canonical(self) -> dict | None:
        """Create canonical link pointing to global collection endpoint.

        Returns:
            A link dict with rel='canonical' pointing to /collections/{collectionId}, or None.
        """
        if not self.parent_ids:
            return None

        return {
            "rel": "canonical",
            "type": MimeTypes.json.value,
            "href": self.resolve(f"collections/{self.collection_id}"),
        }

    def link_duplicate(self) -> list[dict] | None:
        """Create duplicate links for alternative scoped collection paths (poly-hierarchy).

        Returns:
            A list of link dicts with rel='duplicate' for other scoped collection paths, or None.
        """
        if not self.parent_ids or len(self.parent_ids) <= 1:
            return None

        # Check if hide_alternate_parents is enabled
        hide_alternate_parents = getattr(
            self.request.app.state, "catalogs_hide_alternate_parents", False
        )
        if hide_alternate_parents:
            return None

        duplicate_links = []
        for parent_id in self.parent_ids:
            if parent_id != self.catalog_id:  # Don't link to self
                duplicate_links.append(
                    {
                        "rel": "duplicate",
                        "type": MimeTypes.json.value,
                        "href": self.resolve(
                            f"catalogs/{parent_id}/collections/{self.collection_id}"
                        ),
                    }
                )
        return duplicate_links if duplicate_links else None


@attr.s
class ScopedItemLinks(BaseLinks):
    """Create inferred links for an item in a scoped catalog context.

    Generates self, parent, collection and root links for an item accessed
    through /catalogs/{catalogId}/collections/{collectionId}/items/{itemId}, so
    clients stay within the catalog they browse.

    Attributes:
        catalog_id: The ID of the catalog (current context).
        collection_id: The ID of the collection.
        item_id: The ID of the item.
    """

    catalog_id: str = attr.ib()
    collection_id: str = attr.ib()
    item_id: str = attr.ib()

    def scoped_collection_link(self, rel: str) -> dict:
        """Return a link to the collection in the scoped context."""
        return {
            "rel": rel,
            "type": MimeTypes.json.value,
            "href": self.resolve(
                f"catalogs/{self.catalog_id}/collections/{self.collection_id}"
            ),
        }

    def link_self(self) -> dict:
        """Return the self link pointing to the scoped item."""
        return {
            "rel": Relations.self.value,
            "type": MimeTypes.geojson.value,
            "href": self.resolve(
                f"catalogs/{self.catalog_id}/collections/{self.collection_id}"
                f"/items/{self.item_id}"
            ),
        }

    def link_parent(self) -> dict:
        """Create the `parent` link pointing to the scoped collection."""
        return self.scoped_collection_link(Relations.parent.value)

    def link_collection(self) -> dict:
        """Create the `collection` link pointing to the scoped collection."""
        return self.scoped_collection_link(Relations.collection.value)


@attr.s
class ScopedItemCollectionLinks(BaseLinks):
    """Create inferred links for an items page in a scoped catalog context.

    Generates self, parent, collection and root links for
    /catalogs/{catalogId}/collections/{collectionId}/items, so the
    collection/parent links stay within the catalog instead of pointing at
    the global /collections/{collectionId}.

    Attributes:
        catalog_id: The ID of the catalog (current context).
        collection_id: The ID of the collection.
    """

    catalog_id: str = attr.ib()
    collection_id: str = attr.ib()

    def scoped_collection_link(self, rel: str) -> dict:
        """Return a link to the collection in the scoped context."""
        return {
            "rel": rel,
            "type": MimeTypes.json.value,
            "href": self.resolve(
                f"catalogs/{self.catalog_id}/collections/{self.collection_id}"
            ),
        }

    def link_self(self) -> dict:
        """Return the self link pointing to the scoped items endpoint."""
        return {
            "rel": Relations.self.value,
            "type": MimeTypes.geojson.value,
            "href": self.resolve(
                f"catalogs/{self.catalog_id}/collections/{self.collection_id}/items"
            ),
        }

    def link_parent(self) -> dict:
        """Create the `parent` link pointing to the scoped collection."""
        return self.scoped_collection_link(Relations.parent.value)

    def link_collection(self) -> dict:
        """Create the `collection` link pointing to the scoped collection."""
        return self.scoped_collection_link(Relations.collection.value)
