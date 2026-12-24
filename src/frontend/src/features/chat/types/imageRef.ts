/** An image attached in the chat: enough for the model to place it in a layout.
 *  A leaf module, so the dispatcher types can name it without importing chat. */
export interface ImageRef {
  id: string;
  name: string;
  width?: number;
  height?: number;
}
