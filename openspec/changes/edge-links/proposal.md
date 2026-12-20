# Experimental relationship links

Let embedded callers name two existing relationships in one database as the ordered endpoints of a third relationship. Use the two source nodes for the physical adjacency and preserve both exact relationship identifiers as properties. This keeps the projection navigable by existing node searches, including when the two facts share no nodes. Follow each link through the caller's graph, checking the logical endpoints. The projection is ordinary graph data with its own read permissions. No new wire entity type or storage format.
