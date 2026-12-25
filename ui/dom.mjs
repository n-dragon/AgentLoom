// Text always goes through text nodes: nothing from a host or a report is parsed as HTML.
export function element(tag, classes, children = []) {
    const node = document.createElement(tag);
    if (classes) node.className = classes;
    node.append(...children.map(child => typeof child === 'string' ? document.createTextNode(child) : child));
    return node;
}
